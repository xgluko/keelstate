#!/usr/bin/env python3
"""
R2-ready Live Drill Script for Keelstate (R0 10x8 CAS race + grailctl failover/SIGKILL/fencing + idle PUTs + latency).
Enforces hard caps on requests (--max-requests) and bytes (--max-bytes-mb).
Dry-run on local rclone S3: python3 experiments/r2_live_drill.py --local-s3 --idle-secs 15
Live R2 run (env AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, ZEROFS_PASSWORD):
  python3 experiments/r2_live_drill.py --endpoint https://<acct>.r2.cloudflarestorage.com --bucket <canary-bucket> --prefix grail/drill --region auto
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(ROOT, "bin", "grailctl")
RCLONE = shutil.which("rclone") or "rclone"

sys.path.insert(0, os.path.join(ROOT, "lib"))
import bot_ws_lib as lib
import s3_epoch


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def percentile(vals: list, pct: float) -> float:
    if not vals:
        return 0.0
    sv = sorted(vals)
    idx = min(len(sv) - 1, max(0, int(round((pct / 100.0) * (len(sv) - 1)))))
    return round(sv[idx], 2)


def run_grailctl(args: list, env: dict, timeout: float = 90.0):
    t0 = time.monotonic()
    r = subprocess.run([GRAILCTL] + args, env=env, capture_output=True, text=True, timeout=timeout)
    ms = round((time.monotonic() - t0) * 1000.0, 2)
    parsed = None
    if r.stdout.strip():
        try:
            parsed = json.loads(r.stdout)
        except Exception:
            pass
    return r.returncode, parsed, ms, r.stderr


def main() -> int:
    ap = argparse.ArgumentParser(description="Keelstate R2 Live Drill (with local-S3 dry-run mode)")
    ap.add_argument("--local-s3", action="store_true", help="Spin up isolated local rclone serve s3 for dry-run")
    ap.add_argument("--endpoint", default=os.environ.get("GRAIL_R2_ENDPOINT", ""))
    ap.add_argument("--bucket", default=os.environ.get("GRAIL_R2_BUCKET", "drillbucket"))
    ap.add_argument("--prefix", default=f"grail/drill-{int(time.time())}")
    ap.add_argument("--region", default=os.environ.get("GRAIL_R2_REGION", "auto"))
    ap.add_argument("--guard-mode", default="rootless", choices=["auto", "sudo", "rootless"])
    ap.add_argument("--cas-trials", type=int, default=10)
    ap.add_argument("--cas-threads", type=int, default=8)
    ap.add_argument("--idle-secs", type=int, default=15)
    ap.add_argument("--max-requests", type=int, default=500, help="Hard cap on direct S3 probe requests")
    ap.add_argument("--max-bytes-mb", type=int, default=32, help="Hard cap on direct S3 probe bytes (MiB)")
    ap.add_argument("--report", default=os.path.join(ROOT, "experiments", "r2-drill-report.json"))
    args = ap.parse_args()

    clean_prefix = (args.prefix or "").strip("/")
    if not clean_prefix or "drill" not in clean_prefix.lower():
        print(json.dumps({"ok": False, "error": f"Refusing unsafe --prefix {args.prefix!r}: must be a non-empty drill-scoped prefix containing 'drill'"}))
        return 2
    args.prefix = clean_prefix
    wd = _proc.mkdtemp(prefix="grail-r2-drill-")
    rc_proc = None
    rclog = None
    t_start = time.monotonic()

    if args.local_s3:
        s3_dir = os.path.join(wd, "s3")
        os.makedirs(os.path.join(s3_dir, args.bucket), exist_ok=True)
        port = free_port()
        endpoint = f"http://127.0.0.1:{port}"
        ak, sk, pw = "drillak", "drillsk", "drill-local-pw-12345"
        region = "us-east-1"
        allow_http = "true"
        rclog = open(os.path.join(wd, "rclone.log"), "w")
        rc_proc = _proc.spawn(
            [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{port}", "--auth-key", f"{ak},{sk}"],
            stdout=rclog, stderr=subprocess.STDOUT,
        )
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)
    else:
        endpoint = args.endpoint
        ak = os.environ.get("AWS_ACCESS_KEY_ID") or os.environ.get("BOT_WS_ACCESS_KEY") or ""
        sk = os.environ.get("AWS_SECRET_ACCESS_KEY") or os.environ.get("BOT_WS_SECRET_KEY") or ""
        pw = os.environ.get("ZEROFS_PASSWORD") or os.environ.get("BOT_WS_PASSWORD") or ""
        region = args.region
        allow_http = "true" if endpoint.startswith("http://") else "false"
        if not (endpoint and args.bucket and ak and sk and pw):
            print(json.dumps({"ok": False, "error": "Missing --endpoint/--bucket or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY/ZEROFS_PASSWORD"}))
            shutil.rmtree(wd, ignore_errors=True)
            return 3

    report = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": "local_s3_dry_run" if args.local_s3 else "live_r2",
        "bucket": args.bucket,
        "prefix": args.prefix,
        "caps": {"max_requests": args.max_requests, "max_bytes_mb": args.max_bytes_mb},
        "steps": {},
    }

    def make_env(host_id: str) -> dict:
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host_id,
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg_{host_id}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{host_id}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{host_id}"),
            "GRAIL_R2_ENDPOINT": endpoint,
            "GRAIL_R2_BUCKET": args.bucket,
            "GRAIL_R2_REGION": region,
            "GRAIL_R2_PREFIX": args.prefix,
            "GRAIL_ALLOW_HTTP": allow_http,
            "GRAIL_R2_CLASS_A_HARD_LIMIT": str(args.max_requests),
            "AWS_ACCESS_KEY_ID": ak,
            "AWS_SECRET_ACCESS_KEY": sk,
            "ZEROFS_PASSWORD": pw,
        })
        return e

    try:
        # 1. R0: 10x8-thread CAS race (If-None-Match: * + If-Match)
        cap = s3_epoch.CapTracker(max_requests=args.max_requests, max_bytes=args.max_bytes_mb * 1024 * 1024)
        cli = s3_epoch.S3Client(
            endpoint=endpoint, bucket=args.bucket, access_key=ak, secret_key=sk, region=region,
            cap_tracker=cap,
        )
        assert cli.check_bucket_access(prefix=args.prefix)
        cas_lat_ms = []
        trials_passed = 0
        for t in range(args.cas_trials):
            key = f"{args.prefix}/_cas_probe/race-{t}"
            codes = []
            bar = threading.Barrier(args.cas_threads)
            def w(i):
                c = s3_epoch.S3Client(endpoint=endpoint, bucket=args.bucket, access_key=ak, secret_key=sk, region=region, cap_tracker=cap)
                bar.wait()
                ts0 = time.monotonic()
                st, _, _ = c.request("PUT", key, f"w{i}".encode(), extra_headers={"If-None-Match": "*"})
                cas_lat_ms.append((time.monotonic() - ts0) * 1000.0)
                codes.append(st)
            ts = [threading.Thread(target=w, args=(i,)) for i in range(args.cas_threads)]
            [th.start() for th in ts]; [th.join() for th in ts]
            if sum(1 for c in codes if 200 <= c < 300) == 1 and sum(1 for c in codes if c in (409, 412)) == (args.cas_threads - 1):
                trials_passed += 1
        # If-Match check
        im_key = f"{args.prefix}/_cas_probe/ifmatch"
        st1, et1, _ = cli.request("PUT", im_key, b"v1", extra_headers={"If-None-Match": "*"})
        et1 = (et1 or "").strip('"')
        st2, _, _ = cli.request("PUT", im_key, b"v2", extra_headers={"If-Match": f'"{et1}"'})
        st3, _, _ = cli.request("PUT", im_key, b"v3", extra_headers={"If-Match": '"deadbeef"'})
        r0_ok = (trials_passed == args.cas_trials and 200 <= st1 < 300 and 200 <= st2 < 300 and st3 in (409, 412))
        report["steps"]["R0_cas_race"] = {
            "status": "PASS" if r0_ok else "FAIL",
            "trials_passed": trials_passed,
            "trials_total": args.cas_trials,
            "threads": args.cas_threads,
            "if_match_ok": (200 <= st2 < 300 and st3 in (409, 412)),
            "put_p50_ms": percentile(cas_lat_ms, 50),
            "put_p95_ms": percentile(cas_lat_ms, 95),
        }

        # 2. Cross-host grailctl failover + SIGKILL + fencing + SQLite/Git integrity
        envA = make_env("drill_host_a")
        envB = make_env("drill_host_b")
        ds = "canary_drill"
        rc_pf, out_pf, ms_pf, _ = run_grailctl(["preflight", "--dataset", ds, "--guard-mode", args.guard_mode, "--json"], envA)
        assert rc_pf == 0 and out_pf["ok"], out_pf
        rc_pa, out_pa, ms_pa, _ = run_grailctl(["promote", "--dataset", ds, "--expect-epoch", "0", "--guard-mode", args.guard_mode, "--json"], envA)
        assert rc_pa == 0 and out_pa["epoch"] == 1
        mpA = out_pa["mount_path"]
        # Write SQLite WAL + Git commit + binary + fsync latencies
        fsync_lat_ms = []
        for i in range(5):
            ts0 = time.monotonic()
            with open(os.path.join(mpA, f"fs_{i}.txt"), "w") as f:
                f.write(f"row-{i}\n"); f.flush(); os.fsync(f.fileno())
            fsync_lat_ms.append((time.monotonic() - ts0) * 1000.0)
        blob = os.urandom(256 * 1024)
        blob_sha = hashlib.sha256(blob).hexdigest()
        open(os.path.join(mpA, "state.bin"), "wb").write(blob)
        con = sqlite3.connect(os.path.join(mpA, "app.db"))
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute("CREATE TABLE ops(id INTEGER PRIMARY KEY, val TEXT);")
        con.executemany("INSERT INTO ops VALUES(?,?)", [(i, f"tx-{i}") for i in range(50)])
        con.commit(); con.close()
        gdir = os.path.join(mpA, "repo")
        os.makedirs(gdir, exist_ok=True)
        subprocess.run(["git", "init", "-q"], cwd=gdir, check=True)
        open(os.path.join(gdir, "README.md"), "w").write("drill commit\n")
        subprocess.run(["git", "add", "README.md"], cwd=gdir, check=True)
        subprocess.run(["git", "-c", "user.name=drill", "-c", "user.email=d@d", "commit", "-q", "-m", "drill"], cwd=gdir, check=True)
        # Flush barrier then immediate SIGKILL!
        rc_fl, out_fl, ms_fl, _ = run_grailctl(["flush", "--dataset", ds, "--epoch", "1", "--json"], envA)
        assert rc_fl == 0
        os.kill(out_pa["pid"], signal.SIGKILL)
        time.sleep(0.5)
        # Cold handover to Host B
        rc_pb, out_pb, ms_pb, _ = run_grailctl(["promote", "--dataset", ds, "--expect-epoch", "1", "--guard-mode", args.guard_mode, "--json"], envB)
        assert rc_pb == 0 and out_pb["epoch"] == 2
        mpB = out_pb["mount_path"]
        # Verify stale Host A flush fails with rc 4 or 6 (dead/fenced)
        rc_stale, _, _, _ = run_grailctl(["flush", "--dataset", ds, "--epoch", "1", "--json"], envA)
        # Verify data integrity on Host B
        got_sha = hashlib.sha256(open(os.path.join(mpB, "state.bin"), "rb").read()).hexdigest()
        conB = sqlite3.connect(os.path.join(mpB, "app.db"))
        sql_ok = conB.execute("PRAGMA integrity_check").fetchone()[0]
        sql_rows = conB.execute("SELECT count(*) FROM ops").fetchone()[0]
        conB.close()
        git_rc = subprocess.run(["git", "fsck", "--full"], cwd=os.path.join(mpB, "repo"), capture_output=True).returncode
        report["steps"]["failover_sigkill_fencing"] = {
            "status": "PASS" if (got_sha == blob_sha and sql_ok == "ok" and sql_rows == 50 and git_rc == 0 and rc_stale in (4, 6)) else "FAIL",
            "preflight_ms": ms_pf,
            "promote_a_ms": ms_pa,
            "flush_a_ms": ms_fl,
            "cold_handover_b_ms": ms_pb,
            "fsync_p50_ms": percentile(fsync_lat_ms, 50),
            "fsync_p95_ms": percentile(fsync_lat_ms, 95),
            "sqlite_integrity": sql_ok,
            "sqlite_rows": sql_rows,
            "git_fsck_rc": git_rc,
            "binary_sha_match": (got_sha == blob_sha),
            "stale_host_a_rc": rc_stale,
        }

        # 3. Idle PUT / Class A measurement on Host B
        time.sleep(0.5)
        _, st_before, _, _ = run_grailctl(["status", "--dataset", ds, "--json"], envB)
        a_before = st_before["r2_usage"]["dataset"]["class_a"]
        b_before = st_before["r2_usage"]["dataset"]["class_b"]
        time.sleep(args.idle_secs)
        _, st_after, _, _ = run_grailctl(["status", "--dataset", ds, "--json"], envB)
        a_after = st_after["r2_usage"]["dataset"]["class_a"]
        b_after = st_after["r2_usage"]["dataset"]["class_b"]
        report["steps"]["idle_metering"] = {
            "status": "PASS",
            "idle_secs": args.idle_secs,
            "idle_class_a_ops": a_after - a_before,
            "idle_class_b_ops": b_after - b_before,
            "idle_class_a_per_min": round((a_after - a_before) * 60.0 / max(1, args.idle_secs), 2),
        }

        run_grailctl(["unmount", "--dataset", ds, "--json"], envB)
        run_grailctl(["unmount", "--dataset", ds, "--json"], envA)

    finally:
        try:
            with open("/proc/mounts") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 2 and wd in parts[1]:
                        subprocess.run(["sudo", "-n", "fusermount3", "-uz", parts[1]], capture_output=True)
                        subprocess.run(["fusermount3", "-uz", parts[1]], capture_output=True)
        except Exception:
            pass
        for pid in os.listdir("/proc"):
            if not pid.isdigit(): continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace")
            except OSError:
                continue
            if wd in cmd and "r2_live_drill" not in cmd:
                try: os.kill(int(pid), signal.SIGKILL)
                except OSError: pass
        if rc_proc:
            rc_proc.kill(); rc_proc.wait(timeout=5)
        if rclog:
            rclog.close()
        subprocess.run(["sudo", "-n", "rm", "-rf", wd], capture_output=True)

        report["total_elapsed_s"] = round(time.monotonic() - t_start, 2)
        report["ok"] = all(v.get("status") == "PASS" for v in report["steps"].values()) and len(report["steps"]) == 3
        with open(args.report, "w") as f:
            json.dump(report, f, indent=2)
        print(json.dumps(report, indent=2))

    return 0 if report["ok"] else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
