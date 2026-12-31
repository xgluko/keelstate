#!/usr/bin/env python3
"""Fleet memory probe (Milestone 1): RSS of N simultaneous idle ZeroFS mounts via bot-ws,
plus RSS while writing ~64 MiB into every mount concurrently. Local rclone S3 only.
Usage: python3 experiments/fleet_mem_probe.py [N]
Writes experiments/fleet-mem-report.json. Cleans up its own mounts/processes."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json, os, shutil, signal, socket, subprocess, sys, tempfile, time

BOT_WS = "./bin/bot-ws"
RCLONE = "rclone"
REPORT = "./experiments/fleet-mem-report.json"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 6
AK, SK, PW = "fleetak", "fleetsk", "fleet-probe-pw"

def mem_avail_mib():
    for line in open("/proc/meminfo"):
        if line.startswith("MemAvailable:"):
            return round(int(line.split()[1]) / 1024, 1)

def rss_mib(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except OSError:
        pass
    return 0.0

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def main():
    wd = _proc.mkdtemp(prefix="zfs-s3-fleetmem-")
    os.makedirs(os.path.join(wd, "s3", "fleetbucket"))
    port = free_port()
    env = dict(os.environ, BOT_WS_S3_URL="s3://fleetbucket", BOT_WS_S3_ENDPOINT=f"http://127.0.0.1:{port}",
               BOT_WS_ACCESS_KEY=AK, BOT_WS_SECRET_KEY=SK, BOT_WS_PASSWORD=PW, BOT_WS_ALLOW_HTTP="true",
               BOT_WS_STATE_DIR=os.path.join(wd, "state"))
    log = open(os.path.join(wd, "rclone.log"), "w")
    rc = _proc.spawn([RCLONE, "serve", "s3", os.path.join(wd, "s3"), "--addr", f"127.0.0.1:{port}",
                           "--auth-key", f"{AK},{SK}"], stdout=log, stderr=subprocess.STDOUT)
    rep = {"timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "n_mounts": N, "samples": []}
    mounted = []
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); break
            except OSError:
                time.sleep(0.1)
        base = mem_avail_mib()
        rep["mem_available_before_mib"] = base
        t0 = time.monotonic()
        for i in range(N):
            mnt = os.path.join(wd, f"mnt{i}")
            r = subprocess.run([BOT_WS, "mount", f"fleet{i}", "--mnt", mnt, "--flush-secs", "10", "--watchdog", "--json"],
                               env=env, capture_output=True, text=True, timeout=60)
            if r.returncode != 0:
                rep["mount_error"] = {"i": i, "rc": r.returncode, "stderr": r.stderr[-500:]}
                break
            mounted.append(f"fleet{i}")
            time.sleep(1.0)
            st = json.loads(subprocess.run([BOT_WS, "status", "--json"], env=env, capture_output=True, text=True, timeout=30).stdout)
            per = [w["rss_mib"] for w in st["workspaces"] if w["mounted"]]
            rep["samples"].append({"mounted": len(per), "per_mount_rss_mib": per,
                                   "sum_rss_mib": round(sum(per), 1), "mem_available_mib": mem_avail_mib()})
        rep["mount_all_s"] = round(time.monotonic() - t0, 2)
        time.sleep(5)
        st = json.loads(subprocess.run([BOT_WS, "status", "--json"], env=env, capture_output=True, text=True, timeout=30).stdout)
        per = [w["rss_mib"] for w in st["workspaces"] if w["mounted"]]
        rep["idle_after_5s"] = {"per_mount_rss_mib": per, "sum_rss_mib": round(sum(per), 1), "mem_available_mib": mem_avail_mib()}

        # concurrent write of 64 MiB into each mount, sampling peak RSS
        writers = []
        for i in range(len(mounted)):
            writers.append(_proc.spawn(["dd", "if=/dev/urandom", f"of={wd}/mnt{i}/blob.bin", "bs=1M", "count=64", "conv=fsync"],
                                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        peak = {}
        peak_sum = 0.0
        min_avail = mem_avail_mib()
        while any(w.poll() is None for w in writers):
            st = json.loads(subprocess.run([BOT_WS, "status", "--json"], env=env, capture_output=True, text=True, timeout=30).stdout)
            cur = {w["workspace"]: w["rss_mib"] for w in st["workspaces"]}
            for k, v in cur.items():
                peak[k] = max(peak.get(k, 0.0), v)
            peak_sum = max(peak_sum, sum(cur.values()))
            min_avail = min(min_avail, mem_avail_mib())
            time.sleep(0.3)
        for w in writers:
            w.wait(timeout=60)
        time.sleep(3)
        rep["concurrent_write_64mib_each"] = {"writer_rcs": [w.returncode for w in writers],
                                             "peak_rss_per_mount_mib": {k: round(v, 1) for k, v in sorted(peak.items())},
                                             "peak_sum_rss_mib": round(peak_sum, 1), "min_mem_available_mib": min_avail}
        time.sleep(10)
        st = json.loads(subprocess.run([BOT_WS, "status", "--json"], env=env, capture_output=True, text=True, timeout=30).stdout)
        per = [w["rss_mib"] for w in st["workspaces"] if w["mounted"]]
        rep["after_write_10s"] = {"per_mount_rss_mib": per, "sum_rss_mib": round(sum(per), 1), "mem_available_mib": mem_avail_mib()}
    finally:
        for ws in mounted:
            subprocess.run([BOT_WS, "unmount", ws], env=env, capture_output=True, timeout=60)
        time.sleep(1)
        left_m = [l.split()[1] for l in open("/proc/mounts") if wd in l.split()[1]]
        for m in left_m:
            subprocess.run(["fusermount3", "-uz", m], capture_output=True)
        # kill any zerofs still referencing this workdir
        left_p = []
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace")
            except OSError:
                continue
            if wd in cmd and "fleet_mem_probe" not in cmd:
                left_p.append(int(pid))
                try: os.kill(int(pid), signal.SIGTERM)
                except OSError: pass
        rc.terminate()
        try: rc.wait(timeout=5)
        except subprocess.TimeoutExpired: rc.kill()
        log.close()
        rep["leftover_mounts_before_cleanup"] = left_m
        rep["leftover_procs_before_cleanup"] = left_p
        shutil.rmtree(wd, ignore_errors=True)
        rep["workdir_removed"] = not os.path.exists(wd)
        rep["mem_available_after_mib"] = mem_avail_mib()
        json.dump(rep, open(REPORT, "w"), indent=2)
        print(json.dumps(rep, indent=2))

if __name__ == "__main__":
    with _proc.session():
        main()
