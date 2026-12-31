#!/usr/bin/env python3
"""
R10 Deep Benchmark: ZeroFS v2.3.7 Activity-Driven Segment Reclamation & GC Policy Verification.
Runs two deterministic empirical scenarios in one command (~3.5 min total):
  - Scenario A (Large-Volume 384 MiB Incompressible Churn, 0 checkpoints):
      Writes 384 MiB (6 x 64 MiB), overwrites 384 MiB (~770 MiB S3 peak), verifies
      physical S3 segment deletion at ~60s (INFLIGHT_FLOOR_SECS) and 100% SHA-256 integrity.
  - Scenario B (Persistent Checkpoint Pause -> Delete -> Reclaim):
      Writes 64 MiB, creates persistent checkpoint cp1, overwrites 64 MiB (~129 MiB peak),
      confirms reclamation pauses while cp1 exists, deletes cp1, and verifies physical S3
      reclamation at ~120s (RECLAIM_RETRY_DELAY 60s + INFLIGHT_FLOOR_SECS 60s) + 100% integrity.
Outputs structured JSON to ./experiments/r10-gc-report.json
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ZEROFS = "./bin/zerofs"
RCLONE = "rclone"
REPORT_PATH = "./experiments/r10-gc-report.json"

AK = "gcak"
SK = "gcsk"
PW = "gc-bench-password-12345"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def s3_stats(root: str) -> dict:
    total_b = 0
    total_cnt = 0
    seg_b = 0
    seg_cnt = 0
    if os.path.exists(root):
        for dp, _, fns in os.walk(root):
            is_seg = (os.path.relpath(dp, root).split(os.sep)[0] == "segments")
            for fn in fns:
                p = os.path.join(dp, fn)
                try:
                    sz = os.path.getsize(p)
                    total_b += sz
                    total_cnt += 1
                    if is_seg:
                        seg_b += sz
                        seg_cnt += 1
                except OSError:
                    pass
    return {
        "total_mib": round(total_b / 1048576, 2),
        "total_objects": total_cnt,
        "segments_mib": round(seg_b / 1048576, 2),
        "segments_count": seg_cnt,
    }


def write_blobs(mnt: str, count: int, size_mib: int) -> dict:
    hashes = {}
    chunk_sz = 4 * 1024 * 1024
    chunks = size_mib // 4
    for i in range(count):
        fn = f"blob_{i}.bin"
        p = os.path.join(mnt, fn)
        h = hashlib.sha256()
        with open(p, "wb") as f:
            for _ in range(chunks):
                b = os.urandom(chunk_sz)
                h.update(b)
                f.write(b)
            f.flush()
            os.fsync(f.fileno())
        hashes[fn] = h.hexdigest()
    return hashes


def verify_blobs(mnt: str, expected: dict) -> bool:
    for fn, exp in expected.items():
        p = os.path.join(mnt, fn)
        if not os.path.exists(p):
            return False
        h = hashlib.sha256()
        with open(p, "rb") as f:
            while True:
                b = f.read(1048576)
                if not b:
                    break
                h.update(b)
        if h.hexdigest() != exp:
            return False
    return True


def start_zerofs(workdir: str, name: str, s3_url: str, s3_endpoint: str):
    zdir = os.path.join(workdir, name)
    cache_dir = os.path.join(zdir, "cache")
    mnt = os.path.join(zdir, "mnt")
    os.makedirs(cache_dir, exist_ok=True)
    os.makedirs(mnt, exist_ok=True)
    cfg = os.path.join(zdir, "zerofs.toml")
    s9 = os.path.join(zdir, "9p.sock")
    sr = os.path.join(zdir, "rpc.sock")
    slog_path = os.path.join(zdir, "srv.log")
    with open(cfg, "w") as f:
        f.write(f'''[cache]
dir = "{cache_dir}"
disk_size_gb = 0.5
memory_size_gb = 0.25
warm_metadata = "filters_index"
[storage]
url = "{s3_url}"
encryption_password = "{PW}"
[servers.ninep]
unix_socket = "{s9}"
[servers.rpc]
unix_socket = "{sr}"
[aws]
access_key_id = "{AK}"
secret_access_key = "{SK}"
endpoint = "{s3_endpoint}"
default_region = "us-east-1"
allow_http = "true"
[lsm]
flush_interval_secs = 5
[reclaim]
repack_min_dead_percent = 10
max_concurrent_repacks = 4
[telemetry]
enabled = false
''')
    env = os.environ.copy()
    env["RUST_LOG"] = "zerofs::fs::store::extent::reclaim=debug,info"
    slog = open(slog_path, "w")
    sp = _proc.spawn([ZEROFS, "run", "-c", cfg], env=env, stdout=slog, stderr=subprocess.STDOUT)
    for _ in range(150):
        if os.path.exists(s9) and os.path.exists(sr):
            break
        time.sleep(0.1)
    mp = _proc.spawn([ZEROFS, "mount", f"unix:{s9}", mnt, "--access", "owner"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(150):
        if f" {mnt} " in open("/proc/mounts").read():
            break
        time.sleep(0.1)
    return {"cfg": cfg, "mnt": mnt, "sp": sp, "mp": mp, "slog": slog, "slog_path": slog_path}


def stop_zerofs(z: dict):
    if f" {z['mnt']} " in open("/proc/mounts").read():
        subprocess.run(["fusermount3", "-u", z["mnt"]], capture_output=True)
        time.sleep(0.15)
        if f" {z['mnt']} " in open("/proc/mounts").read():
            subprocess.run(["fusermount3", "-uz", z["mnt"]], capture_output=True)
    for p in (z["mp"], z["sp"]):
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    z["slog"].close()


def main() -> int:
    t_all = time.monotonic()
    workdir = _proc.mkdtemp(prefix="zfs-s3-gc-r10-", dir="/tmp")
    s3_dir = os.path.join(workdir, "s3")
    os.makedirs(os.path.join(s3_dir, "gcbucket"), exist_ok=True)
    port = find_free_port()
    endpoint = f"http://127.0.0.1:{port}"
    rp = _proc.spawn([RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{port}", "--auth-key", f"{AK},{SK}"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    try:
        for _ in range(50):
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)

        # ---- Scenario A: 384 MiB incompressible overwrite (0 checkpoints) ----
        print("=== Scenario A: 384 MiB Incompressible Churn (0 checkpoints) ===", flush=True)
        za = start_zerofs(workdir, "scen_a", "s3://gcbucket/scen_a", endpoint)
        s3_a = os.path.join(s3_dir, "gcbucket", "scen_a")
        try:
            write_blobs(za["mnt"], 6, 64)
            subprocess.run([ZEROFS, "flush", "-c", za["cfg"]], check=True, capture_output=True)
            a_init = s3_stats(s3_a)

            hashes_a = write_blobs(za["mnt"], 6, 64)
            subprocess.run([ZEROFS, "flush", "-c", za["cfg"]], check=True, capture_output=True)
            a_peak = s3_stats(s3_a)
            t_a0 = time.monotonic()
            print(f"  init={a_init['total_mib']} MiB, peak={a_peak['total_mib']} MiB ({a_peak['segments_count']} segs)", flush=True)

            a_first_drop_s = None
            a_after = a_peak
            for i in range(1, 17):  # up to 80s
                time.sleep(5)
                cur = s3_stats(s3_a)
                if cur["total_mib"] < a_peak["total_mib"] - 10.0 and a_first_drop_s is None:
                    a_first_drop_s = round(time.monotonic() - t_a0, 1)
                a_after = cur
                if i % 2 == 0 or a_first_drop_s is not None:
                    print(f"  t+{i*5:2d}s: S3={cur['total_mib']} MiB ({cur['segments_count']} segs)", flush=True)
                if cur["total_mib"] < a_peak["total_mib"] - 200.0 and i >= 14:
                    break

            a_integrity = verify_blobs(za["mnt"], hashes_a)
            a_reclaimed = round(a_peak["total_mib"] - a_after["total_mib"], 2)
        finally:
            stop_zerofs(za)

        a_logs = [l.strip() for l in open(za["slog_path"]) if "deleted dead segment" in l or "reclamation:" in l]
        scen_a = {
            "logical_live_mib": 384,
            "initial_s3_mib": a_init["total_mib"],
            "peak_s3_mib": a_peak["total_mib"],
            "after_gc_s3_mib": a_after["total_mib"],
            "reclaimed_mib": a_reclaimed,
            "first_reclaim_drop_s": a_first_drop_s,
            "segments_peak": a_peak["segments_count"],
            "segments_after": a_after["segments_count"],
            "post_gc_integrity_ok": a_integrity,
            "status": "PASS" if (a_reclaimed >= 200.0 and a_integrity) else "FAIL",
            "reclaim_logs": a_logs[-8:],
        }

        # ---- Scenario B: Persistent Checkpoint Pause -> Delete -> Reclaim ----
        print("=== Scenario B: Persistent Checkpoint Pause -> Delete -> Reclaim ===", flush=True)
        zb = start_zerofs(workdir, "scen_b", "s3://gcbucket/scen_b", endpoint)
        s3_b = os.path.join(s3_dir, "gcbucket", "scen_b")
        try:
            write_blobs(zb["mnt"], 1, 64)
            subprocess.run([ZEROFS, "flush", "-c", zb["cfg"]], check=True, capture_output=True)
            b_init = s3_stats(s3_b)

            subprocess.run([ZEROFS, "checkpoint", "create", "-c", zb["cfg"], "cp1"], check=True, capture_output=True)
            hashes_b = write_blobs(zb["mnt"], 1, 64)
            subprocess.run([ZEROFS, "flush", "-c", zb["cfg"]], check=True, capture_output=True)
            time.sleep(8)  # Let reclaimer hit "paused by persistent checkpoint"
            b_held = s3_stats(s3_b)

            subprocess.run([ZEROFS, "checkpoint", "delete", "-c", zb["cfg"], "cp1"], check=True, capture_output=True)
            subprocess.run([ZEROFS, "flush", "-c", zb["cfg"]], check=True, capture_output=True)
            t_b0 = time.monotonic()
            print(f"  init={b_init['total_mib']} MiB, held_with_cp1={b_held['total_mib']} MiB ({b_held['segments_count']} segs)", flush=True)

            b_reclaim_s = None
            b_after = b_held
            for i in range(1, 31):  # up to 150s (60s backoff + 60s safety window + margin)
                time.sleep(5)
                cur = s3_stats(s3_b)
                b_after = cur
                if cur["total_mib"] < b_held["total_mib"] - 30.0:
                    b_reclaim_s = round(time.monotonic() - t_b0, 1)
                    print(f"  t+{i*5:3d}s: RECLAIMED -> S3={cur['total_mib']} MiB ({cur['segments_count']} segs)", flush=True)
                    break
                if i % 4 == 0:
                    print(f"  t+{i*5:3d}s: S3={cur['total_mib']} MiB ({cur['segments_count']} segs)", flush=True)

            b_integrity = verify_blobs(zb["mnt"], hashes_b)
            b_reclaimed = round(b_held["total_mib"] - b_after["total_mib"], 2)
        finally:
            stop_zerofs(zb)

        b_logs = [l.strip() for l in open(zb["slog_path"]) if "paused by persistent" in l or "deleted dead segment" in l or "reclamation:" in l]
        paused_seen = any("paused by persistent checkpoint" in l for l in b_logs)
        scen_b = {
            "logical_live_mib": 64,
            "initial_s3_mib": b_init["total_mib"],
            "held_with_cp1_s3_mib": b_held["total_mib"],
            "after_cp_delete_s3_mib": b_after["total_mib"],
            "reclaimed_mib": b_reclaimed,
            "reclaim_lag_s": b_reclaim_s,
            "pause_logged_while_cp_held": paused_seen,
            "post_gc_integrity_ok": b_integrity,
            "status": "PASS" if (b_reclaimed >= 55.0 and paused_seen and b_integrity) else "FAIL",
            "reclaim_logs": b_logs[-8:],
        }

        overall = "PASS" if (scen_a["status"] == "PASS" and scen_b["status"] == "PASS") else "FAIL"
        report = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "status": overall,
            "total_elapsed_s": round(time.monotonic() - t_all, 1),
            "scenario_a_384m_churn": scen_a,
            "scenario_b_checkpoint_pause_and_reclaim": scen_b,
            "zerofs_gc_constants": {
                "INFLIGHT_FLOOR_SECS": 60,
                "RECLAIM_RETRY_DELAY_SECS": 60,
                "CHECKPOINT_GRACE_SECS": 30,
                "ORPHAN_SWEEP_INTERVAL_HOURS": 24,
            },
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(report, f, indent=2)
        print(f"\n=== R10 FINAL RESULT: {overall} ({report['total_elapsed_s']}s) ===")
        print(json.dumps({"status": overall, "scen_a": {k: v for k, v in scen_a.items() if k != "reclaim_logs"},
                          "scen_b": {k: v for k, v in scen_b.items() if k != "reclaim_logs"}}, indent=2))
        return 0 if overall == "PASS" else 1
    finally:
        if rp.poll() is None:
            rp.terminate()
            try:
                rp.wait(timeout=5)
            except subprocess.TimeoutExpired:
                rp.kill()
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
