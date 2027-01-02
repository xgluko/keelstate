#!/usr/bin/env python3
"""Compare a Rust (or other native) Keelstate binary with the Python implementation.

Follows the shared BENCH v1 protocol (dashboard BENCH.md) and
keelstate-rs scripts/bench_vs_python.py: fixed seed-13 dataset, history seeded by
the Python reference, warmups, interleaved AB/BA rounds, exact child Peak RSS.

Example (from the repository root):
  python3 bench/rust_vs_python.py --python . --rust /path/to/keelstate-rs/target/release/keelstate \
      --cache-state cached --scale 0.1 --out bench-results/rust-vs-python.json

Storage is a local rclone S3 server behind the counting proxy from workload.py,
so S3 request counts are recorded per command. Only loopback endpoints are used.

The Python bytecode-cache state (--cache-state cached|nocache) is applied to the
Python tree before every Python command and recorded in the result. Rust has no
bytecode cache; the state is still recorded so results are comparable across runs.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
from time import perf_counter

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cachestate  # noqa: E402
import workload  # noqa: E402

BUCKET, PREFIX, DATASET = "bench-bucket", "bench", "bot-bench"
AK, SK, MK = "bench-ak", "bench-sk", "bench-master-key-0123456789abcdef"
ROUNDS = {"startup": 30, "history_list": 20, "history_restore": 10, "history_snapshot": 10}
WARMUPS = 3
MIB = 1024 ** 2

RSS_SRC = r'''
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
int main(int argc, char **argv) {
    if (argc < 3) return 99;
    const char *outpath = argv[1];
    pid_t pid = fork();
    if (pid == 0) { execvp(argv[2], &argv[2]); _exit(127); }
    if (pid < 0) return 98;
    int status = 0;
    struct rusage ru;
    if (wait4(pid, &status, 0, &ru) < 0) return 97;
    FILE *f = fopen(outpath, "w");
    if (f) { fprintf(f, "%ld\n", ru.ru_maxrss); fclose(f); }
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
    return 1;
}
'''


def make_dataset(out):
    """BENCH v1 dataset, seed 13: 303 files, 9,332,385 bytes."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(13)
    dedup = b"".join((f"shared record {i % 97}: ".encode() + rng.randbytes(24)) for i in range(20000))
    (out / "large-a.bin").write_bytes(dedup * 4)
    (out / "large-b.bin").write_bytes(dedup * 4)
    (out / "large-c.bin").write_bytes(dedup[100:] * 3)
    small = out / "small"
    small.mkdir(exist_ok=True)
    for i in range(300):
        (small / f"f{i:03d}.txt").write_text(f"file {i}\n" * (20 + i % 50))
    files = [p for p in out.rglob("*") if p.is_file()]
    return len(files), sum(p.stat().st_size for p in files)


def tree_digest(root):
    out = {}
    for dp, _, fs in os.walk(root):
        for f in fs:
            p = Path(dp) / f
            out[str(p.relative_to(root))] = (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mode & 0o777)
    return out


def stats(xs):
    med = statistics.median(xs)
    s = sorted(xs)
    return dict(median_ms=round(med, 3),
                mad_ms=round(statistics.median([abs(x - med) for x in xs]), 3),
                p95_ms=round(s[min(len(s) - 1, int(0.95 * len(s)))], 3),
                n=len(xs), runs_ms=[round(x, 3) for x in xs])


def build_rss_helper(tmp):
    cc = shutil.which("cc") or shutil.which("gcc")
    if not cc:
        return None
    src, exe = Path(tmp) / "rss_wrap.c", Path(tmp) / "rss_wrap"
    src.write_text(RSS_SRC)
    r = subprocess.run([cc, "-O2", str(src), "-o", str(exe)], capture_output=True)
    return exe if r.returncode == 0 else None


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalS3:
    """rclone S3 on loopback, fronted by the counting proxy."""

    def __init__(self, rclone, root):
        self.rclone, self.root = rclone, Path(root)
        (self.root / "s3" / BUCKET).mkdir(parents=True)
        self.meter = workload.Meter()
        self.backend = free_port()
        self.proc = None

    def __enter__(self):
        try:
            return self._start()
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def _start(self):
        auth = AK + "," + SK
        self.log = (self.root / "rclone.log").open("wb")
        self.proc = subprocess.Popen([str(self.rclone), "serve", "s3", str(self.root / "s3"), "--addr",
                                      f"127.0.0.1:{self.backend}", "--auth-key", auth],
                                     stdout=self.log, stderr=subprocess.STDOUT,
                                     env=dict(os.environ, HOME=str(self.root)))
        self.meter.backend = self.backend
        deadline = perf_counter() + 10
        while True:
            if self.proc.poll() is not None or perf_counter() > deadline:
                raise RuntimeError("rclone startup failed")
            try:
                socket.create_connection(("127.0.0.1", self.backend), timeout=.2).close()
                break
            except OSError:
                threading.Event().wait(.05)
        self.thread = threading.Thread(target=self.meter.serve_forever, args=(.05,), daemon=True)
        self.thread.start()
        self.endpoint = f"http://127.0.0.1:{self.meter.server_port}"
        return self

    def counts(self):
        return dict(self.meter.snapshot())

    def __exit__(self, *exc):
        thread = getattr(self, "thread", None)
        if thread is not None:
            self.meter.shutdown()
            thread.join()
            self.thread = None
        self.meter.server_close()
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            self.proc = None
        if getattr(self, "log", None) is not None:
            self.log.close()
            self.log = None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--python", type=Path, required=True, help="Python Keelstate tree")
    ap.add_argument("--rust", type=Path, required=True, help="Rust keelstate binary (release build)")
    ap.add_argument("--cache-state", choices=cachestate.STATES, default="cached",
                    help="Python bytecode-cache state (default cached, as BENCH v1)")
    ap.add_argument("--scale", type=float, default=1.0, help="multiply BENCH v1 round counts (min 3 rounds)")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rclone", type=Path, default=None)
    ap.add_argument("--rust-label", default="rust")
    ap.add_argument("--pythonpath", default=None,
                    help="extra PYTHONPATH for both sides (e.g. a directory with cryptography>=51)")
    args = ap.parse_args()

    py_root = args.python.resolve()
    rs_bin = args.rust.resolve()
    py_ks = py_root / "bin/keelstate"
    for p in (py_ks, rs_bin):
        if not os.access(p, os.X_OK):
            ap.error(f"missing executable {p}")
    rclone = args.rclone or shutil.which("rclone")
    if not rclone or not os.access(rclone, os.X_OK):
        ap.error("rclone not found")
    label = args.rust_label
    names = ["python", label]

    tmp = Path(tempfile.mkdtemp(prefix="ks-rvp-")).resolve()
    try:
        return run(args, py_root, py_ks, rs_bin, Path(rclone).resolve(), names, label, tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def run(args, py_root, py_ks, rs_bin, rclone, names, label, tmp):
    src = tmp / "dataset"
    nfiles, nbytes = make_dataset(src)
    state = args.cache_state
    cache_log = []

    def set_cache():
        info = cachestate.apply(py_root, state)
        cache_log.append(info["cached_files"])
        return info

    initial_cache = set_cache()
    rss_helper = build_rss_helper(tmp)
    report = dict(protocol="BENCH v1", schema="keelstate-rust-vs-python/1",
                  meta=dict(started=dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                            platform=platform.platform(), cpu_count=os.cpu_count(),
                            loadavg_start=list(os.getloadavg()), python_version=platform.python_version(),
                            python_cache_tag=sys.implementation.cache_tag,
                            dataset_files=nfiles, dataset_bytes=nbytes, scale=args.scale,
                            warmups=WARMUPS, interleaving="AB/BA: order swapped every round",
                            storage="local rclone S3 behind counting proxy",
                            python_tree=str(py_root), rust_binary=str(rs_bin),
                            impls={"python": str(py_ks), label: str(rs_bin)}),
                  cache_state=dict(requested=state, python_cached_files=initial_cache["cached_files"],
                                   python_cached_file_list=initial_cache["files"],
                                   applied="before every Python command",
                                   bytecode_writes_disabled=True,
                                   rust="native binary, no Python bytecode cache"),
                  equiv={}, workloads={}, s3_requests={}, rss_mib={}, footprint_mib={},
                  order=[], failures={}, notes=[])

    with LocalS3(rclone, tmp / "store") as s3:
        regs, cfgs, envs = {}, {}, {}
        for n in names:
            reg = tmp / f"reg_{n}"
            reg.mkdir(mode=0o700)
            regs[n] = reg
            cfg = tmp / f"cfg_{n}.json"
            cfg.write_text(json.dumps(dict(
                schema_version=1, host_id="host-bench",
                r2=dict(endpoint=s3.endpoint, bucket=BUCKET, prefix=PREFIX, region="auto"),
                allow_http=True, registry_dir=str(reg), runtime_dir=str(tmp / f"rt_{n}"),
                mount_root=str(tmp / f"mnt_{n}"), sync_profile="default", flush_secs=10,
                guard_mode="none", datasets=[dict(id=DATASET, pitr_enabled=True, source_dir=str(src))])))
            cfgs[n] = cfg
            env = {k: v for k, v in os.environ.items()
                   if k not in ("PYTHONDONTWRITEBYTECODE", "PYTHONPYCACHEPREFIX")}
            env.update(HOME=str(tmp), GRAIL_BUNDLE=f"{AK}:{SK}:{MK}", AWS_ACCESS_KEY_ID=AK,
                       AWS_SECRET_ACCESS_KEY=SK, GRAIL_ALLOW_HTTP="1", GRAIL_HOST_ID="host-bench",
                       GRAIL_R2_ENDPOINT=s3.endpoint, GRAIL_R2_BUCKET=BUCKET, GRAIL_R2_PREFIX=PREFIX,
                       PYTHONDONTWRITEBYTECODE="1")
            if args.pythonpath:
                env["PYTHONPATH"] = args.pythonpath + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
            envs[n] = env

        def exe(n):
            return [str(py_ks)] if n == "python" else [str(rs_bin)]

        def flags(n):
            return ["--config", str(cfgs[n]), "--registry-dir", str(regs[n]), "--dataset", DATASET, "--json"]

        counter = [0]

        def command(n, wl):
            if wl == "startup":
                return exe(n) + ["--help"], None
            if wl == "history_list":
                return exe(n) + ["history", "list"] + flags(n), None
            if wl == "history_restore":
                counter[0] += 1
                d = tmp / f"out_{n}_{counter[0]}"
                return (exe(n) + ["history", "restore"] + flags(n) + ["--at", "txg:2", "--to", str(d)], d)
            if wl == "history_snapshot":
                return (exe(n) + ["history", "snapshot"] + flags(n) +
                        ["--source", str(src), "--no-epoch-check", "--force"], None)
            raise ValueError(wl)

        def run_once(n, wl, rss=False):
            if n == "python":
                set_cache()
            cmd, outdir = command(n, wl)
            rss_file = tmp / "rss.txt"
            if rss and rss_helper:
                if rss_file.exists():
                    rss_file.unlink()
                cmd = [str(rss_helper), str(rss_file)] + cmd
            before = s3.counts()
            t0 = perf_counter()
            p = subprocess.run(cmd, env=envs[n], capture_output=True, timeout=300)
            ms = (perf_counter() - t0) * 1000
            after = s3.counts()
            reqs = {k: after.get(k, 0) - before.get(k, 0) for k in workload.CATEGORIES}
            peak = None
            if rss and rss_helper and rss_file.exists():
                peak = int(rss_file.read_text().strip()) / 1024
            if outdir is not None:
                digest = tree_digest(outdir) if outdir.is_dir() and p.returncode == 0 else None
                shutil.rmtree(outdir, ignore_errors=True)
            else:
                digest = None
            if p.returncode != 0:
                report["failures"].setdefault(n, {})[wl] = (
                    f"rc={p.returncode}: " + (p.stderr or p.stdout).decode(errors="replace")[-600:])
                return None, reqs, p.stdout, digest, peak
            return ms, reqs, p.stdout, digest, peak

        # Seed history with the Python reference: TXG 1, change one file, TXG 2.
        set_cache()
        seed = exe("python") + ["history", "snapshot"] + flags("python") + [
            "--source", str(src), "--no-epoch-check", "--force"]
        p = subprocess.run(seed, env=envs["python"], capture_output=True, timeout=300)
        if p.returncode:
            raise SystemExit("seeding TXG 1 failed: " + (p.stderr or p.stdout).decode(errors="replace")[-800:])
        with (src / "small/f000.txt").open("a") as f:
            f.write("TXG 2 delta!\n")
        want = tree_digest(src)
        p = subprocess.run(seed, env=envs["python"], capture_output=True, timeout=300)
        if p.returncode:
            raise SystemExit("seeding TXG 2 failed: " + (p.stderr or p.stdout).decode(errors="replace")[-800:])

        # Equivalence checks (BENCH v1 section 7).
        for n in names:
            eq = {}
            ms, reqs, out, _, _ = run_once(n, "history_list")
            eq["list_ok"] = ms is not None
            eq["list_s3_requests"] = reqs
            try:
                entries = json.loads(out).get("entries", [])
                txgs = sorted({e.get("txg") for e in entries if isinstance(e, dict)})
            except Exception:
                txgs = []
            eq["list_txgs"] = txgs
            ms, reqs, out, digest, _ = run_once(n, "history_restore")
            eq["restore_ok"] = ms is not None
            eq["restore_s3_requests"] = reqs
            eq["restore_identical"] = digest is not None and {k: v[0] for k, v in digest.items()} == \
                {k: v[0] for k, v in want.items()}
            eq["restore_modes_identical"] = digest == want
            eq["restore_files"] = len(digest) if digest else 0
            _, _, out, _, _ = run_once("python", "history_list")
            try:
                before_txgs = sorted({e.get("txg") for e in json.loads(out).get("entries", [])})
            except Exception:
                before_txgs = []
            eq["python_list_txgs_before_snapshot"] = before_txgs
            ms, reqs, out, _, _ = run_once(n, "history_snapshot")
            eq["snapshot_ok"] = ms is not None
            eq["snapshot_s3_requests"] = reqs
            try:
                snap = json.loads(out)
                eq["snapshot_txg"] = snap.get("txg", (snap.get("uberblock") or {}).get("txg"))
            except Exception:
                eq["snapshot_txg"] = None
            _, _, out, _, _ = run_once("python", "history_list")
            try:
                py_txgs = sorted({e.get("txg") for e in json.loads(out).get("entries", [])})
            except Exception:
                py_txgs = []
            # The snapshot must create a new TXG (head + 1), not report an existing one.
            eq["snapshot_visible_to_python"] = bool(
                eq["snapshot_txg"] and before_txgs and eq["snapshot_txg"] == max(before_txgs) + 1
                and eq["snapshot_txg"] in py_txgs and eq["snapshot_txg"] not in before_txgs)
            eq["python_list_txgs_after_snapshot"] = py_txgs
            report["equiv"][n] = eq
            print(n, "equiv", json.dumps(eq), file=sys.stderr, flush=True)

        for wl, base_rounds in ROUNDS.items():
            rounds = max(3, int(round(base_rounds * args.scale)))
            active = [n for n in names if wl not in report["failures"].get(n, {})]
            for _ in range(WARMUPS):
                for n in active:
                    run_once(n, wl)
            samples = {n: [] for n in active}
            reqs_seen = {n: [] for n in active}
            orders = []
            for r in range(rounds):
                order = active if r % 2 == 0 else list(reversed(active))
                orders.append(list(order))
                for n in order:
                    if n not in active:
                        continue
                    ms, reqs, _, _, _ = run_once(n, wl)
                    if ms is None:
                        active = [x for x in active if x != n]
                        continue
                    samples[n].append(ms)
                    reqs_seen[n].append(sum(reqs.values()))
            report["workloads"][wl] = {n: stats(v) for n, v in samples.items() if v}
            report["s3_requests"][wl] = {n: dict(median=statistics.median(v), values=sorted(set(v)))
                                         for n, v in reqs_seen.items() if v}
            report["order"].append(dict(workload=wl, rounds=orders))
            print(wl, {n: report["workloads"][wl][n]["median_ms"] for n in report["workloads"][wl]},
                  file=sys.stderr, flush=True)

        for n in names:
            vals = []
            if rss_helper and "history_restore" not in report["failures"].get(n, {}):
                for _ in range(3):
                    _, _, _, _, peak = run_once(n, "history_restore", rss=True)
                    if peak:
                        vals.append(peak)
            report["rss_mib"][n] = round(statistics.median(vals), 2) if vals else None

    # Footprint.
    report["footprint_mib"]["python"] = round(sum(
        p.stat().st_size for sub in ("bin", "lib") for p in (py_root / sub).rglob("*")
        if p.is_file() and "__pycache__" not in p.parts) / MIB, 3)
    with tempfile.TemporaryDirectory(prefix="ks-strip-") as st:
        cp = Path(st) / "keelstate"
        shutil.copy2(rs_bin, cp)
        stripped = False
        if shutil.which("strip"):
            stripped = subprocess.run(["strip", str(cp)], capture_output=True).returncode == 0
        report["footprint_mib"][label] = round(cp.stat().st_size / MIB, 3)
        report["meta"]["rust_stripped"] = stripped

    # Delayed-ACK caveat (BENCH v1 section 5).
    wl_r, wl_l = report["workloads"].get("history_restore", {}), report["workloads"].get("history_list", {})
    rq = report["s3_requests"].get("history_restore", {})
    if "python" in wl_r and label in wl_r and "python" in wl_l and label in wl_l:
        same = rq.get("python", {}).get("median") == rq.get(label, {}).get("median")
        for slow, fast in (("python", label), (label, "python")):
            if same and wl_r[slow]["median_ms"] > 5 * wl_r[fast]["median_ms"] and \
                    wl_l[slow]["median_ms"] < 5 * wl_l[fast]["median_ms"]:
                report["notes"].append(
                    f"{slow} restore is >5x slower than {fast} with the same S3 request count while list is "
                    "not: possible TCP delayed-ACK stall on local S3; do not claim this as a speedup without checking")

    # Dashboard metrics format (metrics/<lang>.json "speed").
    def speed(n):
        w = report["workloads"]
        return {
            "startup_ms": w.get("startup", {}).get(n, {}).get("median_ms"),
            "history_list_ms": w.get("history_list", {}).get(n, {}).get("median_ms"),
            "history_restore_ms": w.get("history_restore", {}).get(n, {}).get("median_ms"),
            "history_snapshot_ms": w.get("history_snapshot", {}).get(n, {}).get("median_ms"),
            "peak_rss_mib": report["rss_mib"].get(n),
            "binary_mib": report["footprint_mib"].get(n),
        }
    report["dashboard_metrics"] = {n: {"lang": n, "speed": speed(n)} for n in names}
    ratios = {}
    for k in ("startup_ms", "history_list_ms", "history_restore_ms", "history_snapshot_ms", "peak_rss_mib"):
        a, b = report["dashboard_metrics"]["python"]["speed"][k], report["dashboard_metrics"][label]["speed"][k]
        ratios[k] = round(a / b, 2) if a and b else None
    report["speedup_python_over_" + label] = ratios
    report["meta"]["loadavg_end"] = list(os.getloadavg())
    report["meta"]["finished"] = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    report["cache_state"]["applied_cached_files_seen"] = sorted(set(cache_log))
    report["cache_state"]["applications"] = len(cache_log)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps(report["dashboard_metrics"], indent=1))
    print("failures", json.dumps(report["failures"]))
    print("wrote", args.out)
    def equiv_ok(e):
        return bool(e.get("list_ok") and {1, 2} <= set(e.get("list_txgs") or []) and e.get("restore_ok")
                    and e.get("restore_identical") and e.get("restore_modes_identical")
                    and e.get("snapshot_ok") and e.get("snapshot_visible_to_python"))
    report["equivalence_passed"] = all(equiv_ok(e) for e in report["equiv"].values())
    args.out.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    ok = not report["failures"] and report["equivalence_passed"]
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
