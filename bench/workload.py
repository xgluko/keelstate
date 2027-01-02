#!/usr/bin/env python3
"""Local Linux Keelstate benchmark. Requires FUSE, rclone and ZeroFS.

Each row in runs is one independent repeat. S3 counts are requests arriving
during the named interval (including background activity). Per-op counts are
interval totals divided by operation count. RSS excludes rclone and the meter.
"""
import argparse
from collections import Counter
from contextlib import closing, contextmanager, suppress
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import random
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
from time import perf_counter, sleep
from urllib.parse import parse_qs, urlsplit

LOCAL = "127.0.0.1"
BUCKET = "keelstate-demo"
PREFIX = "keelstate/demo"
DATASET = "demo-bot"
MIB = 1024 ** 2
CATEGORIES = ("s3_class_a", "s3_class_b", "s3_delete")
HOP = {"connection", "keep-alive", "proxy-connection", "transfer-encoding",
       "content-length", "trailer", "upgrade", "te", "expect",
       "proxy-authenticate", "proxy-authorization"}


def classify(method, target):
    if method == "DELETE":
        return "s3_delete"
    if method in ("PUT", "POST", "LIST"):
        return "s3_class_a"
    if method == "GET":
        url = urlsplit(target)
        key = url.path.removeprefix("/").partition("/")[2]
        if not key or {"list-type", "prefix", "delimiter"}.intersection(
                parse_qs(url.query, keep_blank_values=True)):
            return "s3_class_a"
    if method in ("GET", "HEAD"):
        return "s3_class_b"
    return "other"


def end_to_end(headers):
    skip = HOP.union(v.strip().lower() for v in headers.get("Connection", "").split(","))
    return [(k, v) for k, v in headers.items() if k.lower() not in skip]


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 20

    def log_message(self, *args):
        pass

    def body(self):
        def exact(size):
            if size < 0:
                raise ValueError("negative body size")
            data = self.rfile.read(size)
            if len(data) != size:
                raise ValueError("short request")
            return data

        def line():
            data = self.rfile.readline(65537)
            if not data.endswith(b"\r\n"):
                raise ValueError("bad chunk framing")
            return data[:-2]

        coding = self.headers.get("Transfer-Encoding", "").lower()
        if not coding:
            return exact(int(self.headers.get("Content-Length", "0")))
        if coding != "chunked":
            raise ValueError("unsupported transfer coding")
        parts = []
        while size := int(line().split(b";", 1)[0], 16):
            parts.append(exact(size))
            if exact(2) != b"\r\n":
                raise ValueError("bad chunk terminator")
        while line():  # consume trailers through the empty line
            pass
        return b"".join(parts)

    def forward(self):
        with self.server.lock:
            self.server.counts[classify(self.command, self.path)] += 1
        try:
            data = self.body()
        except (OSError, ValueError):
            self.send_error(400)
            return
        try:
            with closing(http.client.HTTPConnection(LOCAL, self.server.backend, timeout=20)) as conn:
                # Preserve the signed Host, path and query exactly.
                conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in end_to_end(self.headers):
                    conn.putheader(name, value)
                if data or self.command in ("PUT", "POST") or "Content-Length" in self.headers:
                    conn.putheader("Content-Length", str(len(data)))
                conn.putheader("Connection", "close")
                conn.endheaders(data)
                with conn.getresponse() as res:
                    payload = res.read()
        except (OSError, http.client.HTTPException):
            self.send_error(502)
            return
        self.send_response_only(res.status, res.reason)
        for name, value in end_to_end(res.headers):
            self.send_header(name, value)
        if self.command == "HEAD" or res.status == 304:
            # HEAD describes the object, even though its response body is empty.
            if (length := res.getheader("Content-Length")) is not None:
                self.send_header("Content-Length", length)
        elif res.status != 204:
            self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        if payload and self.command != "HEAD":
            self.wfile.write(payload)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = do_OPTIONS = do_LIST = forward


class Meter(ThreadingHTTPServer):
    request_queue_size = 64

    def __init__(self):
        super().__init__((LOCAL, 0), Proxy)
        self.lock = threading.Lock()
        self.counts = Counter()

    def snapshot(self):
        with self.lock:
            return self.counts.copy()


def processes(root, zerofs, rclone):
    """Find this repeat's children, including detached servers and watchdogs."""
    marker = os.fsencode(f"KS_BENCH_ROOT={root}")
    prefix = os.fsencode(str(root) + "/")
    for proc in Path("/proc").iterdir():
        if not proc.name.isdecimal():
            continue
        try:
            if proc.stat().st_uid != os.getuid():
                continue
            args = (proc / "cmdline").read_bytes()
            if not args or (prefix not in args and
                            marker not in (proc / "environ").read_bytes().split(b"\0")):
                continue
            exe = (proc / "exe").readlink()
            if exe == zerofs or args.startswith(os.fsencode(zerofs) + b"\0"):
                role = "zerofs"
            elif exe == rclone or args.startswith(os.fsencode(rclone) + b"\0"):
                role = "rclone"
            elif exe.name.startswith("python"):
                role = "python"
            else:
                continue
            yield proc, role
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue


class Sampler:
    def __init__(self, owned):
        self.owned = owned
        self.stop = threading.Event()
        self.peak_zero = self.peak_total = 0
        self.error = None
        self.thread = threading.Thread(target=self.monitor, daemon=True)

    def monitor(self):
        try:
            while not self.stop.is_set():
                start = perf_counter()
                rss = Counter()
                for proc, role in self.owned():
                    if role != "rclone":
                        with suppress(FileNotFoundError, ProcessLookupError):
                            for line in (proc / "status").read_text().splitlines():
                                if line.startswith("VmRSS:"):
                                    rss[role] += int(line.split()[1])
                                    break
                self.peak_zero = max(self.peak_zero, rss["zerofs"])
                self.peak_total = max(self.peak_total, rss.total())
                self.stop.wait(max(0, start + .05 - perf_counter()))
        except Exception as exc:
            self.error = exc


def mounted(roots, path):
    """rootless guard mode exposes the dataset as a symlink to the FUSE mount."""
    if not path.is_dir():
        return False
    real = path.resolve()
    all_mounts = [m for r in (roots if isinstance(roots, (list, tuple)) else (roots,)) for m in mounts(r)]
    return any(real == m or real.is_relative_to(m) for m in all_mounts)


def mounts(root):
    if isinstance(root, (list, tuple)):
        return sorted({m for r in root for m in mounts(r)}, key=lambda p: len(p.parts), reverse=True)
    result = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        raw = line.split()[4]
        path = Path(re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), raw))
        if path.is_relative_to(root):
            result.append(path)
    return sorted(result, key=lambda p: len(p.parts), reverse=True)


def cleanup(root, owned, extra_roots=()):
    roots = [root, *extra_roots]
    # Never recurse into a still-mounted dataset, even on a failed repeat.
    for path in mounts(roots):
        for tool in ("fusermount3", "fusermount", "umount"):
            if shutil.which(tool):
                with suppress(OSError, subprocess.TimeoutExpired):
                    cmd = [tool, "-u", path] if tool != "umount" else [tool, path]
                    if subprocess.run(cmd, capture_output=True, timeout=2).returncode == 0:
                        break
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for proc, _ in owned():
            with suppress(ProcessLookupError):
                os.kill(int(proc.name), sig)
        deadline = perf_counter() + 1
        while (list(owned()) or mounts(roots)) and perf_counter() < deadline:
            sleep(.05)
    left, active = list(owned()), mounts(roots)
    if left or active:
        raise RuntimeError(f"leaks under {roots}: processes={left}, mounts={active}")
    shutil.rmtree(root)
    for extra in extra_roots:
        # The runtime directory lives on /dev/shm and is not inside root.
        if not mounts(extra):
            shutil.rmtree(extra, ignore_errors=True)


@contextmanager
def storage(root, binary, env, meter):
    (root / "s3" / BUCKET).mkdir(parents=True)
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        meter.backend = sock.getsockname()[1]
    auth = env["AWS_ACCESS_KEY_ID"] + "," + env["AWS_SECRET_ACCESS_KEY"]
    log = root / "rclone.log"
    with log.open("wb") as output:
        server = subprocess.Popen([binary, "serve", "s3", root / "s3", "--addr",
                                   f"{LOCAL}:{meter.backend}", "--auth-key", auth],
                                  env=env, stdout=output, stderr=subprocess.STDOUT)
    try:
        deadline = perf_counter() + 5
        while True:
            if server.poll() is not None or perf_counter() > deadline:
                raise RuntimeError("rclone startup failed " + log.read_text(errors="replace")[-2000:])
            try:
                socket.create_connection((LOCAL, meter.backend), timeout=.2).close()
                break
            except OSError:
                sleep(.05)
        thread = threading.Thread(target=meter.serve_forever, args=(.05,), daemon=True)
        thread.start()
        try:
            yield
            if server.poll() is not None:
                raise RuntimeError("rclone exited during benchmark")
        finally:
            meter.shutdown()
            thread.join()
    finally:
        server.terminate()
        try:
            server.wait(timeout=2)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


def workload(root, rt_root, ctl, meter):
    row = {}
    a, b, c = (root / f"mnt-{h}" / DATASET for h in "abc")

    @contextmanager
    def interval(name, n=1):
        before = meter.snapshot()
        yield
        counts = meter.snapshot() - before
        for key in CATEGORIES:
            row[f"{name}_{key}" + ("_per_op" if n > 1 else "")] = counts[key] / n

    def timed(host, action, name):
        with interval(name):
            row[name + "_ms"] = ctl(host, action)

    before_cold = meter.snapshot()
    timed("a", "promote", "cold_promote")
    if not mounted((root, rt_root), a):
        raise RuntimeError(f"missing mount {a}")
    # Wait for stock ZeroFS async 256-shard startup sweep to go quiet (250ms S3 silence, max 1.5s)
    # identically for baseline and candidate, and record total cold+sweep Class A calls.
    settle_deadline = perf_counter() + 1.5
    last_snap = meter.snapshot()
    quiet_since = perf_counter()
    while perf_counter() < settle_deadline:
        sleep(0.05)
        cur_snap = meter.snapshot()
        if cur_snap != last_snap:
            last_snap = cur_snap
            quiet_since = perf_counter()
        elif perf_counter() - quiet_since >= 0.25:
            break
    sweep_counts = meter.snapshot() - before_cold
    row["cold_plus_sweep_s3_class_a"] = sweep_counts["s3_class_a"]
    row["cold_plus_sweep_s3_class_b"] = sweep_counts["s3_class_b"]
    samples = []
    block = b"x" * 4096
    with (a / "sync").open("wb") as f, interval("fsync_4k", 30):
        for _ in range(30):
            f.write(block)
            f.flush()
            start = perf_counter()
            os.fsync(f.fileno())
            samples.append((perf_counter() - start) * 1000)
    quantiles = statistics.quantiles(samples, n=100, method="inclusive")
    for p in (50, 95, 99):
        row[f"fsync_4k_ms_p{p}"] = quantiles[p - 1]

    rng = random.Random(42)
    chunks = [rng.randbytes(MIB) for _ in range(16)]
    with interval("seq_write"):
        start = perf_counter()
        with (a / "seq").open("wb") as f:
            for chunk in chunks:
                f.write(chunk)
            f.flush()
            os.fsync(f.fileno())
        ctl("a", "flush")
        row["seq_write_mb_s"] = 16 / (perf_counter() - start)
    with interval("seq_read"):
        start = perf_counter()
        with (a / "seq").open("rb") as f:
            readback = [f.read(MIB) for _ in chunks]
        row["seq_read_mb_s"] = 16 / (perf_counter() - start)
    if readback != chunks:
        raise RuntimeError("warm read mismatch")

    small = a / "small"
    small.mkdir()
    data = block[:1024]
    with interval("small_files"):
        start = perf_counter()
        for i in range(200):
            (small / str(i)).write_bytes(data)
        row["flush_ms"] = ctl("a", "flush")
        row["small_files_ops_s"] = 200 / (perf_counter() - start)
    with interval("status", 5):
        row["status_ms"] = statistics.median(ctl("a", "status") for _ in range(5))

    timed("b", "promote", "handover")
    if not mounted((root, rt_root), b) or (b / "seq").read_bytes() != b"".join(chunks):
        raise RuntimeError("host-b takeover verification failed")
    (b / "marker").write_bytes(b"host-b")
    ctl("b", "flush")
    ctl("b", "unmount")
    ctl("a", "unmount", ignore=True)
    timed("a", "promote", "failback")
    if not mounted((root, rt_root), a) or (a / "marker").read_bytes() != b"host-b":
        raise RuntimeError("host-a failback verification failed")
    # Warm-standby handover: preflight on standby host-c (as in fleet/keelstate-failover.sh), then promote!
    ctl("c", "preflight")
    ctl("a", "flush")
    ctl("a", "unmount")
    timed("c", "promote", "handover_warm")
    if not mounted((root, rt_root), c) or (c / "marker").read_bytes() != b"host-b":
        raise RuntimeError("host-c warm handover verification failed")
    timed("c", "unmount", "unmount")
    return row


def repeat(args):
    root = Path(tempfile.mkdtemp(prefix="ksb-")).resolve()
    shm_base = Path("/dev/shm") if Path("/dev/shm").is_dir() else Path(tempfile.gettempdir())
    rt_root = Path(tempfile.mkdtemp(prefix="ksb-rt-", dir=shm_base)).resolve()

    def owned():
        return processes(root, args.zerofs, args.rclone)

    try:
        with Meter() as meter:
            endpoint = f"http://{LOCAL}:{meter.server_port}"
            env = dict(PATH=os.environ.get("PATH", os.defpath), HOME=str(root), TMPDIR=str(root),
                       KS_BENCH_ROOT=str(root), PYTHONDONTWRITEBYTECODE="1",
                       AWS_ACCESS_KEY_ID="demodemoaccess", AWS_SECRET_ACCESS_KEY="demodemosecret",
                       GRAIL_R2_ENDPOINT=endpoint, GRAIL_R2_BUCKET=BUCKET, GRAIL_R2_PREFIX=PREFIX,
                       GRAIL_R2_REGION="us-east-1", GRAIL_ALLOW_HTTP="1",
                       ZEROFS_PASSWORD="demo-only-password", GRAIL_ZEROFS_BIN=str(args.zerofs))
            for h in "abc":
                config = dict(schema_version=1, host_id=f"host-{h}", registry_dir=str(root / f"state-{h}"),
                              runtime_dir=str(rt_root / f"rt-{h}"), mount_root=str(root / f"mnt-{h}"),
                              zerofs_bin=str(args.zerofs), r2=dict(endpoint=endpoint, bucket=BUCKET,
                              prefix=PREFIX, region="us-east-1", allow_http=True))
                (root / f"cfg-{h}.json").write_text(json.dumps(config))

            def ctl(host, action, ignore=False):
                cmd = [args.repo / "bin/keelstate", action]
                if action == "promote":
                    cmd.extend(["--guard-mode", "rootless"])
                cmd.extend(["--json", "--config", root / f"cfg-{host}.json",
                            "--r2-config", "none", "--dataset", DATASET])
                start = perf_counter()
                result = subprocess.run(cmd, cwd=args.repo, env=env, capture_output=True,
                                        text=True, timeout=20)
                ms = (perf_counter() - start) * 1000
                if result.returncode and not ignore:
                    raise RuntimeError(f"{host} {action} rc={result.returncode}: "
                                       f"{result.stdout[-1500:]} {result.stderr[-1500:]}")
                return ms

            with storage(root, args.rclone, env, meter):
                sampler = Sampler(owned)
                sampler.thread.start()
                try:
                    row = workload(root, rt_root, ctl, meter)
                except BaseException:
                    for h in "cba":
                        with suppress(Exception):
                            ctl(h, "unmount", ignore=True)
                    raise
                finally:
                    sampler.stop.set()
                    sampler.thread.join()
                if sampler.error:
                    raise sampler.error
                if not sampler.peak_zero:
                    raise RuntimeError("no ZeroFS RSS samples")
                row.update(peak_zerofs_rss_mib=sampler.peak_zero / 1024,
                           peak_rss_mib=sampler.peak_total / 1024)
                return row
    finally:
        cleanup(root, owned, (rt_root,))


def _terminate(signum, frame):
    raise SystemExit(128 + signum)


def main():
    # Turn SIGTERM (e.g. from the orchestrator's timeout) into an exception so
    # repeat()'s finally block unmounts and stops this repeat's processes.
    signal.signal(signal.SIGTERM, _terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("repo", "zerofs", "rclone", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--cache-state", choices=("cached", "nocache"), default=None,
                        help="apply this bytecode-cache state to --repo before every repeat "
                             "and record it in the result (default: leave the tree as is, record observed)")
    args = parser.parse_args()
    if args.repeats < 1 or args.warmup < 0:
        parser.error("repeats must be positive and warmup nonnegative")
    for name in ("repo", "zerofs", "rclone"):
        setattr(args, name, getattr(args, name).resolve())
    for path in (args.repo / "bin/keelstate", args.zerofs, args.rclone):
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"missing executable {path}")
    if not Path("/dev/fuse").exists():
        parser.error("requires /dev/fuse")
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import cachestate
    runs = []
    cache_log = []
    for i in range(-args.warmup, args.repeats):
        if args.cache_state:
            cache_log.append(cachestate.apply(args.repo, args.cache_state)["cached_files"])
        before = cachestate.cached_files(args.repo)
        start = perf_counter()
        row = repeat(args)
        after = cachestate.cached_files(args.repo)
        row_cache = dict(cached_files_before=len(before), cached_files_after=len(after),
                         files_before=before, files_after=after,
                         source_modules=cachestate.source_modules(args.repo))
        elapsed = perf_counter() - start
        if i >= 0:
            row["bytecode_cache"] = row_cache
            runs.append(row)
        print(args.label, "warmup" if i < 0 else f"repeat {i+1}", f"{elapsed:.2f}s",
              "over 35s target" if elapsed > 35 else "", file=sys.stderr)
    report = dict(schema_version=1, label=args.label, repo=str(args.repo),
                  zerofs=str(args.zerofs), rclone=str(args.rclone), warmup=args.warmup,
                  repeats=args.repeats, seq_read="warm host-a", runs=runs,
                  cache_state=args.cache_state or "unchanged",
                  cache_state_applied_files=cache_log,
                  bytecode_writes_disabled=True,
                  python_cache_tag=sys.implementation.cache_tag,
                  harness_python=sys.executable, cli_python=cachestate.cli_python(),
                  teardown=dict(leaked_zerofs=0, leaked_rclone=0, leaked_mounts=0))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
