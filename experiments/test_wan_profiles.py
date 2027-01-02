#!/usr/bin/env python3
"""
WAN Latency Benchmarks & Regression Suite (R17-R20) for ZFS-on-S3 (ZeroFS + bot-ws).
Single-command run: python3 ./experiments/test_wan_profiles.py
Builds the local WAN proxy if needed. Use --report PATH to save a JSON report.
The obsolete remote probe runs only with --remote.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib
import json
import math
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BOT_WS = os.path.join(ROOT, "bin", "bot-ws")
ZEROFS = os.path.join(ROOT, "bin", "zerofs")
WAN_PROXY = os.path.join(ROOT, "bin", "wan-s3-proxy")
RCLONE = "rclone"
REMOTESSH = "<SSH_KEY_PATH>"
REPORT_PATH = None

AK = "wanak"
SK = "wansk"
PW = "wan-bench-pw-2026"

PROFILES = [
    {"id": "local_0ms", "label": "Local (0 ms)", "rtt_ms": 0, "jitter_ms": 0},
    {"id": "us_20ms", "label": "US-US (20 ms ± 3 ms)", "rtt_ms": 20, "jitter_ms": 3},
    {"id": "eu_60ms", "label": "EU (60 ms ± 8 ms)", "rtt_ms": 60, "jitter_ms": 8},
    {"id": "ru_us_150ms", "label": "RU-US (150 ms ± 20 ms)", "rtt_ms": 150, "jitter_ms": 20},
]


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"Port 127.0.0.1:{port} did not become ready within {timeout}s")


def read_mem_available_gib() -> float:
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return round(int(line.split()[1]) / (1024 * 1024), 2)
    return 0.0


def is_mounted(mnt: str) -> bool:
    mnt = os.path.abspath(mnt)
    with open("/proc/mounts") as f:
        return any(line.split()[1] == mnt for line in f if len(line.split()) >= 2)


def percentile(values: list, pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 2)
    return round(s[f] + (s[c] - s[f]) * (k - f), 2)


def stats_summary(values: list) -> dict:
    if not values:
        return {"n": 0, "min_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "max_ms": 0.0, "avg_ms": 0.0}
    return {
        "n": len(values),
        "min_ms": round(min(values), 2),
        "p50_ms": percentile(values, 50),
        "p95_ms": percentile(values, 95),
        "max_ms": round(max(values), 2),
        "avg_ms": round(sum(values) / len(values), 2),
    }


def http_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_bot_ws(args: list, env: dict, check: bool = True, timeout: float = 120.0):
    r = subprocess.run([BOT_WS] + args, env=env, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(
            f"bot-ws {' '.join(args)} failed (rc={r.returncode}):\nSTDOUT: {r.stdout}\nSTDERR: {r.stderr}"
        )
    parsed = None
    if r.stdout.strip().startswith("{"):
        try:
            parsed = json.loads(r.stdout)
        except Exception:
            pass
    return r.returncode, parsed, r.stdout, r.stderr


REMOTE = False
LOCAL_ONLY = False


def parse_args():
    import argparse
    parser = argparse.ArgumentParser(description="Local WAN latency regression tests")
    parser.add_argument("--local-only", action="store_true", help="run only the zero-latency R17 profile")
    parser.add_argument("--remote", action="store_true", help="also run the optional R20 remote probe")
    parser.add_argument("--report", help="write the JSON report to this path")
    return parser.parse_args()
_wan_runtime = {}


def make_env(endpoint: str, state_dir: str, bucket: str = "wanbucket") -> dict:
    env = os.environ.copy()
    env.update({
        "BOT_WS_S3_URL": f"s3://{bucket}",
        "BOT_WS_S3_ENDPOINT": endpoint,
        "BOT_WS_ACCESS_KEY": AK,
        "BOT_WS_SECRET_KEY": SK,
        "BOT_WS_PASSWORD": PW,
        "BOT_WS_ALLOW_HTTP": "true",
        "BOT_WS_STATE_DIR": state_dir,
        "BOT_WS_RUNTIME_DIR": runtime_for(state_dir),
    })
    return env


def runtime_for(state_dir: str) -> str:
    # Keep workspace names such as ws-r19-* out of the shared /dev/shm runtime.
    if state_dir not in _wan_runtime:
        workdir = os.path.dirname(state_dir)
        _wan_runtime[state_dir] = os.path.join(workdir, "rt", str(len(_wan_runtime)))
    return _wan_runtime[state_dir]


class ProxyHandle:
    def __init__(self, upstream_url: str, rtt_ms: int, jitter_ms: int, log_path: str):
        self.port = find_free_port()
        self.stats_port = find_free_port()
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self.stats_base = f"http://127.0.0.1:{self.stats_port}"
        self._log = open(log_path, "w")
        self.proc = _proc.spawn(
            [
                WAN_PROXY,
                "-listen", f"127.0.0.1:{self.port}",
                "-upstream", upstream_url,
                "-rtt-ms", str(rtt_ms),
                "-jitter-ms", str(jitter_ms),
                "-stats-port", str(self.stats_port),
            ],
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        wait_port(self.port, timeout=10.0)
        wait_port(self.stats_port, timeout=10.0)

    def reset_stats(self) -> None:
        http_json(f"{self.stats_base}/__reset")

    def get_stats(self) -> dict:
        return http_json(f"{self.stats_base}/__stats")

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self._log.close()


def force_cleanup_mounts(workdir: str) -> None:
    """Unmount any FUSE or overlayfs mounts under workdir."""
    mounts = []
    try:
        with open("/proc/mounts") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[1].startswith(workdir):
                    mounts.append((parts[1], parts[2]))
    except Exception:
        pass
    # Unmount deepest paths first
    for mnt, fstype in sorted(mounts, key=lambda x: len(x[0]), reverse=True):
        if "fuse" in fstype:
            subprocess.run(["fusermount3", "-uz", mnt], capture_output=True)
        else:
            subprocess.run(["sudo", "-n", "umount", "-l", mnt], capture_output=True)


def run_r20_remote_probe() -> dict:
    """R20: Live box <-> remote host WAN probe (read-only if rclone is missing; never installs anything on remote host)."""
    # 1. Direct TCP connect RTT to <REMOTE_HOST_IP>:22 (10 samples)
    tcp_rtts = []
    tcp_err = None
    for _ in range(10):
        try:
            t0 = time.perf_counter()
            s = socket.create_connection(("<REMOTE_HOST_IP>", 22), timeout=5)
            dt = (time.perf_counter() - t0) * 1000.0
            s.close()
            tcp_rtts.append(round(dt, 2))
            time.sleep(0.05)
        except Exception as e:
            tcp_err = str(e)
            break

    # 2. Tailscale ping RTT to <TAILNET_IP> (5 samples)
    ts_rtts = []
    ts_direct_info = ""
    try:
        r_ts = subprocess.run(
            ["tailscale", "--socket=<TAILSCALE_SOCKET>", "ping", "-c", "5", "<TAILNET_IP>"],
            capture_output=True, text=True, timeout=20,
        )
        for line in r_ts.stdout.splitlines():
            m = re.search(r"in\s+([0-9.]+)ms", line)
            if m:
                ts_rtts.append(float(m.group(1)))
            if "via" in line and not ts_direct_info:
                ts_direct_info = line.strip()
    except Exception as e:
        ts_direct_info = f"tailscale ping error: {e}"

    # 3. Check remote host /tmp space, rclone, and SSH exec RTT via <SSH_KEY_PATH>
    if not os.path.exists(REMOTESSH):
        return {
            "status": "PASS (RTT-only)",
            "reason": "remotessh wrapper not found; measured direct TCP RTT only",
            "tcp_rtt_direct": stats_summary(tcp_rtts),
            "tailscale_ping_rtt": stats_summary(ts_rtts),
        }

    ssh_rtts = []
    for _ in range(5):
        t0 = time.perf_counter()
        r_true = subprocess.run([REMOTESSH, "true"], capture_output=True, text=True, timeout=20)
        dt = (time.perf_counter() - t0) * 1000.0
        if r_true.returncode == 0:
            ssh_rtts.append(round(dt, 2))

    r_chk = subprocess.run(
        [REMOTESSH, "df -BG --output=avail /tmp | tail -n 1; which rclone || echo NO_RCLONE"],
        capture_output=True, text=True, timeout=20,
    )
    lines = [ln.strip() for ln in r_chk.stdout.splitlines() if ln.strip()]
    avail_gb = None
    has_rclone = False
    if lines:
        m = re.search(r"(\d+)", lines[0])
        if m:
            avail_gb = int(m.group(1))
    if len(lines) >= 2 and lines[1] != "NO_RCLONE":
        has_rclone = True

    if not has_rclone or (avail_gb is not None and avail_gb < 2):
        reason_parts = []
        if not has_rclone:
            reason_parts.append("rclone not installed on remote host")
        if avail_gb is not None and avail_gb < 2:
            reason_parts.append(f"/tmp free {avail_gb} GiB < 2 GiB")
        reason_parts.append("per safety policy nothing installed on remote host")
        return {
            "status": "PASS (RTT-only)",
            "reason": "; ".join(reason_parts),
            "remote_tmp_avail_gib": avail_gb,
            "remote_has_rclone": has_rclone,
            "tcp_rtt_direct_remote_host_22": stats_summary(tcp_rtts),
            "tailscale_ping_tailnet_peer": stats_summary(ts_rtts),
            "tailscale_route_sample": ts_direct_info,
            "ssh_exec_rtt_remotessh_true": stats_summary(ssh_rtts),
            "tcp_error": tcp_err,
        }

    # If rclone were present and /tmp >= 2 GiB, we'd run the live forwarded test here.
    return {
        "status": "SKIP",
        "reason": "unexpected remote host state",
        "remote_tmp_avail_gib": avail_gb,
        "remote_has_rclone": has_rclone,
    }


def ensure_proxy():
    global WAN_PROXY
    if os.path.lexists(WAN_PROXY):
        if not (os.path.isfile(WAN_PROXY) and os.access(WAN_PROXY, os.X_OK)):
            raise RuntimeError(f"WAN proxy is not an executable file: {WAN_PROXY}")
        return
    go = shutil.which("go")
    if not go:
        raise RuntimeError("WAN proxy is missing and Go is required to build tools/wan-s3-proxy (Go 1.24 or later)")
    build_dir = _proc.mkdtemp(prefix="keelstate-wan-build-")
    output = os.path.join(build_dir, "wan-s3-proxy")
    env = dict(os.environ, GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local")
    print("[INFO] Building WAN proxy from tools/wan-s3-proxy", flush=True)
    subprocess.run([go, "build", "-p", "2", "-o", output, "."],
                   cwd=os.path.join(ROOT, "tools", "wan-s3-proxy"),
                   env=env, check=True, timeout=180)
    WAN_PROXY = output


def main() -> int:
    global PROFILES
    if LOCAL_ONLY:
        PROFILES = [p for p in PROFILES if p["id"] == "local_0ms"]
    ensure_proxy()
    t_start = time.monotonic()
    workdir = _proc.mkdtemp(prefix="zfs-s3-wan-")
    s3_dir = os.path.join(workdir, "s3data")
    os.makedirs(os.path.join(s3_dir, "wanbucket"), exist_ok=True)
    rclone_port = find_free_port()
    rclone_url = f"http://127.0.0.1:{rclone_port}"
    rclone_log = open(os.path.join(workdir, "rclone.log"), "w")
    rclone_p = _proc.spawn(
        [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{rclone_port}", "--auth-key", f"{AK},{SK}"],
        stdout=rclone_log, stderr=subprocess.STDOUT,
    )

    active_proxies = []
    report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "workdir": workdir,
        "mem_available_start_gib": read_mem_available_gib(),
        "results": {},
    }

    try:
        wait_port(rclone_port, timeout=10.0)
        print(f"[INFO] rclone serve s3 ready on {rclone_url}, MemAvail={report['mem_available_start_gib']} GiB", flush=True)

        # ==================== Seed 128 MiB Dataset for R17 (direct 0ms) ====================
        print("[INFO] Seeding 128 MiB incompressible dataset into ws-r17...", flush=True)
        seed_state = os.path.join(workdir, "state_seed")
        seed_mnt = os.path.join(workdir, "mnt_seed")
        env_seed = make_env(rclone_url, seed_state)
        t_seed0 = time.monotonic()
        run_bot_ws(
            ["mount", "ws-r17", "--mnt", seed_mnt, "--flush-secs", "10", "--mem-gb", "0.25", "--disk-gb", "0.5", "--json"],
            env_seed,
        )
        hello_payload = b"hello-from-128mib-wan-dataset-" + hashlib.sha256(b"zfs-s3-r17").hexdigest().encode()
        hello_sha = hashlib.sha256(hello_payload).hexdigest()
        with open(os.path.join(seed_mnt, "hello.txt"), "wb") as f:
            f.write(hello_payload)
            f.flush()
            os.fsync(f.fileno())

        # 16 x 8 MiB = 128 MiB incompressible random blobs
        blob_dir = os.path.join(seed_mnt, "blobs")
        os.makedirs(blob_dir, exist_ok=True)
        total_seed_bytes = len(hello_payload)
        for i in range(16):
            chunk = os.urandom(8 * 1024 * 1024)
            with open(os.path.join(blob_dir, f"blob_{i:02d}.bin"), "wb") as f:
                f.write(chunk)
            total_seed_bytes += len(chunk)

        run_bot_ws(["unmount", "ws-r17", "--json"], env_seed)
        seed_s = round(time.monotonic() - t_seed0, 2)
        print(f"[INFO] Seeded {total_seed_bytes / (1024*1024):.2f} MiB in {seed_s}s", flush=True)

        # ==================== R17: WAN Cold-Start Handover ====================
        r17_profiles = {}
        r17_all_ok = True
        for prof in PROFILES:
            pid = prof["id"]
            proxy = ProxyHandle(rclone_url, prof["rtt_ms"], prof["jitter_ms"], os.path.join(workdir, f"proxy_r17_{pid}.log"))
            active_proxies.append(proxy)
            try:
                proxy.reset_stats()
                st_dir = os.path.join(workdir, f"state_r17_{pid}")
                mnt_dir = os.path.join(workdir, f"mnt_r17_{pid}")
                env_p = make_env(proxy.endpoint, st_dir)

                t0 = time.monotonic()
                _, ho_res, _, _ = run_bot_ws(
                    ["handover", "ws-r17", "--mnt", mnt_dir, "--flush-secs", "10", "--mem-gb", "0.125", "--disk-gb", "0.5", "--json"],
                    env_p,
                )
                t_read0 = time.monotonic()
                got = open(os.path.join(mnt_dir, "hello.txt"), "rb").read()
                first_read_ms = round((time.monotonic() - t_read0) * 1000.0, 2)
                total_ready_s = round(time.monotonic() - t0, 3)

                pstats = proxy.get_stats()
                get_cnt = pstats["by_method"].get("GET", 0)
                head_cnt = pstats["by_method"].get("HEAD", 0)
                put_cnt = pstats["by_method"].get("PUT", 0)
                bytes_out = pstats["bytes_out"]
                bytes_in = pstats["bytes_in"]
                pct_fetched = round((bytes_out / total_seed_bytes) * 100.0, 4)

                ok = (hashlib.sha256(got).hexdigest() == hello_sha) and (pct_fetched <= 1.0)
                if not ok:
                    r17_all_ok = False

                r17_profiles[pid] = {
                    "ok": ok,
                    "rtt_ms": prof["rtt_ms"],
                    "jitter_ms": prof["jitter_ms"],
                    "handover_cli_ready_s": ho_res.get("time_to_ready_s"),
                    "total_ready_plus_read_s": total_ready_s,
                    "first_read_ms": first_read_ms,
                    "s3_requests": pstats["requests"],
                    "s3_get_count": get_cnt,
                    "s3_head_count": head_cnt,
                    "s3_put_count": put_cnt,
                    "bytes_out": bytes_out,
                    "bytes_out_mib": round(bytes_out / (1024 * 1024), 4),
                    "bytes_in": bytes_in,
                    "pct_of_dataset": pct_fetched,
                    "status_codes": pstats["status_codes"],
                }
                print(f"[R17:{pid}] ready={total_ready_s}s first_read={first_read_ms}ms GET={get_cnt} bytes_out={r17_profiles[pid]['bytes_out_mib']}MiB ({pct_fetched}%)", flush=True)
                run_bot_ws(["unmount", "ws-r17", "--json"], env_p)
            finally:
                proxy.close()

        report["results"]["R17"] = {
            "status": "PASS" if r17_all_ok else "FAIL",
            "dataset_mib": round(total_seed_bytes / (1024 * 1024), 2),
            "seed_time_s": seed_s,
            "profiles": r17_profiles,
        }

        if LOCAL_ONLY:
            return 0 if r17_all_ok else 1

        # ==================== R18: WAN Commit & Workload Latency ====================
        r18_profiles = {}
        r18_all_ok = True
        for prof in PROFILES:
            pid = prof["id"]
            ws_name = f"ws-r18-{pid}"
            proxy = ProxyHandle(rclone_url, prof["rtt_ms"], prof["jitter_ms"], os.path.join(workdir, f"proxy_r18_{pid}.log"))
            active_proxies.append(proxy)
            try:
                st_dir = os.path.join(workdir, f"state_r18_{pid}")
                mnt_dir = os.path.join(workdir, f"mnt_r18_{pid}")
                env_p = make_env(proxy.endpoint, st_dir)
                run_bot_ws(
                    ["mount", ws_name, "--mnt", mnt_dir, "--flush-secs", "10", "--mem-gb", "0.125", "--disk-gb", "0.5", "--json"],
                    env_p,
                )

                # (a) 10x small file write + fsync
                proxy.reset_stats()
                fsync_lat = []
                for i in range(10):
                    fpath = os.path.join(mnt_dir, f"fsync_{i:02d}.bin")
                    payload = os.urandom(4096)
                    t0 = time.perf_counter()
                    with open(fpath, "wb") as f:
                        f.write(payload)
                        f.flush()
                        os.fsync(f.fileno())
                    fsync_lat.append((time.perf_counter() - t0) * 1000.0)
                st_fsync = proxy.get_stats()

                # (b) git commit (core.fsync=all) x 3 commits
                repo = os.path.join(mnt_dir, "repo")
                os.makedirs(repo, exist_ok=True)
                subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.email", "wan@test.local"], cwd=repo, check=True)
                subprocess.run(["git", "config", "user.name", "WAN Bench"], cwd=repo, check=True)
                proxy.reset_stats()
                git_lat = []
                for c in range(3):
                    for fidx in range(3):
                        with open(os.path.join(repo, f"mod_{fidx}.py"), "w") as f:
                            f.write(f"# commit {c} file {fidx}\nval = {c * 10 + fidx}\n")
                    t0 = time.perf_counter()
                    subprocess.run(["git", "-c", "core.fsync=all", "add", "."], cwd=repo, check=True)
                    subprocess.run(["git", "-c", "core.fsync=all", "commit", "-q", "-m", f"commit-{c}"], cwd=repo, check=True)
                    git_lat.append((time.perf_counter() - t0) * 1000.0)
                st_git = proxy.get_stats()
                fsck = subprocess.run(["git", "fsck", "--full"], cwd=repo, capture_output=True, text=True)
                git_ok = (fsck.returncode == 0)

                # (c) 10x SQLite WAL INSERT transactions (synchronous=FULL)
                db_path = os.path.join(mnt_dir, "wal_bench.db")
                con = sqlite3.connect(db_path, timeout=30.0)
                con.execute("PRAGMA journal_mode=WAL")
                con.execute("PRAGMA synchronous=FULL")
                con.execute("CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT)")
                con.commit()
                proxy.reset_stats()
                sql_lat = []
                sql_errors = 0
                for i in range(10):
                    t0 = time.perf_counter()
                    try:
                        con.execute("INSERT INTO events(body) VALUES (?)", (f"event-{pid}-{i}-" + "x" * 128,))
                        con.commit()
                    except Exception as e:
                        sql_errors += 1
                        print(f"[R18:{pid}] SQLite error on tx {i}: {e}", flush=True)
                    sql_lat.append((time.perf_counter() - t0) * 1000.0)
                st_sql = proxy.get_stats()
                ic = con.execute("PRAGMA integrity_check").fetchone()[0]
                row_cnt = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
                con.close()
                sql_ok = (sql_errors == 0 and ic == "ok" and row_cnt == 10)

                prof_ok = git_ok and sql_ok
                if not prof_ok:
                    r18_all_ok = False

                r18_profiles[pid] = {
                    "ok": prof_ok,
                    "rtt_ms": prof["rtt_ms"],
                    "fsync_10x": {
                        **stats_summary(fsync_lat),
                        "s3_put_count": st_fsync["by_method"].get("PUT", 0),
                        "s3_requests": st_fsync["requests"],
                    },
                    "git_commit_3x": {
                        **stats_summary(git_lat),
                        "s3_put_count": st_git["by_method"].get("PUT", 0),
                        "s3_requests": st_git["requests"],
                        "git_fsck_ok": git_ok,
                    },
                    "sqlite_wal_10x": {
                        **stats_summary(sql_lat),
                        "s3_put_count": st_sql["by_method"].get("PUT", 0),
                        "s3_requests": st_sql["requests"],
                        "errors": sql_errors,
                        "integrity_check": ic,
                        "row_count": row_cnt,
                    },
                }
                print(
                    f"[R18:{pid}] fsync_p50={r18_profiles[pid]['fsync_10x']['p50_ms']}ms(PUT={r18_profiles[pid]['fsync_10x']['s3_put_count']}) "
                    f"git_p50={r18_profiles[pid]['git_commit_3x']['p50_ms']}ms(PUT={r18_profiles[pid]['git_commit_3x']['s3_put_count']}) "
                    f"sql_p50={r18_profiles[pid]['sqlite_wal_10x']['p50_ms']}ms(PUT={r18_profiles[pid]['sqlite_wal_10x']['s3_put_count']},err={sql_errors})",
                    flush=True,
                )
                run_bot_ws(["unmount", ws_name, "--json"], env_p)
            finally:
                proxy.close()

        report["results"]["R18"] = {
            "status": "PASS" if r18_all_ok else "FAIL",
            "profiles": r18_profiles,
        }

        # ==================== R19: WAN Branching & Fencing (60ms EU & 150ms RU-US) ====================
        r19_profiles = {}
        r19_all_ok = True
        for prof in [p for p in PROFILES if p["id"] in ("eu_60ms", "ru_us_150ms")]:
            pid = prof["id"]
            ws_name = f"ws-r19-{pid}"
            proxy = ProxyHandle(rclone_url, prof["rtt_ms"], prof["jitter_ms"], os.path.join(workdir, f"proxy_r19_{pid}.log"))
            active_proxies.append(proxy)
            try:
                st_a = os.path.join(workdir, f"state_r19a_{pid}")
                st_b = os.path.join(workdir, f"state_r19b_{pid}")
                mnt_a = os.path.join(workdir, f"mnt_r19a_{pid}")
                mnt_b = os.path.join(workdir, f"mnt_r19b_{pid}")
                mnt_br = os.path.join(workdir, f"mnt_r19br_{pid}")
                mnt_br_rest = os.path.join(workdir, f"mnt_r19br_rest_{pid}")
                env_a = make_env(proxy.endpoint, st_a)
                env_b = make_env(proxy.endpoint, st_b)

                # Mount Bot A with --watchdog
                run_bot_ws(
                    ["mount", ws_name, "--mnt", mnt_a, "--flush-secs", "5", "--mem-gb", "0.125", "--disk-gb", "0.5", "--watchdog", "--json"],
                    env_a,
                )
                os.makedirs(os.path.join(mnt_a, "docs"), exist_ok=True)
                with open(os.path.join(mnt_a, "docs/shared.txt"), "w") as f:
                    f.write("base-line-1\nbase-line-2\n")
                with open(os.path.join(mnt_a, "docs/delme.txt"), "w") as f:
                    f.write("delete-me-in-branch\n")
                env_a.pop("BOT_WS_ALLOW_EXPERIMENTAL_BRANCHES", None)
                rc_default, _, _, err_default = run_bot_ws(
                    ["checkpoint", "create", ws_name, "c0", "--json"], env_a, check=False,
                )
                if rc_default != 2 or "--allow-persistent-checkpoint" not in err_default:
                    raise RuntimeError(f"Default persistent checkpoint creation was not rejected: rc={rc_default} stderr={err_default}")
                run_bot_ws(["checkpoint", "--allow-persistent-checkpoint", "create", ws_name, "c0", "--json"], env_a)
                # R19 explicitly exercises the experimental branch feature.
                env_a["BOT_WS_ALLOW_EXPERIMENTAL_BRANCHES"] = "1"
                env_b["BOT_WS_ALLOW_EXPERIMENTAL_BRANCHES"] = "1"

                # 1. branch create
                proxy.reset_stats()
                t0 = time.monotonic()
                _, br_create, _, _ = run_bot_ws(
                    ["branch", "create", ws_name, "br1", "--from", "c0", "--mnt", mnt_br, "--json"],
                    env_b,
                )
                br_create_s = round(time.monotonic() - t0, 3)
                st_br_create = proxy.get_stats()

                # Edit, add, delete (whiteout) inside branch
                with open(os.path.join(mnt_br, "docs/shared.txt"), "a") as f:
                    f.write(f"edited-on-{pid}\n")
                with open(os.path.join(mnt_br, "docs/new_br1.txt"), "w") as f:
                    f.write(f"created-on-{pid}\n")
                os.unlink(os.path.join(mnt_br, "docs/delme.txt"))

                # 2. branch sync
                proxy.reset_stats()
                t0 = time.monotonic()
                _, br_sync, _, _ = run_bot_ws(["branch", "sync", ws_name, "br1", "--json"], env_b)
                br_sync_s = round(time.monotonic() - t0, 3)
                st_br_sync = proxy.get_stats()

                # Wipe local branch overlay completely (simulate box loss)
                subprocess.run(["sudo", "-n", "umount", "-l", mnt_br], capture_output=True)
                subprocess.run(["sudo", "-n", "rm", "-rf", os.path.join(st_b, "branches", ws_name, "br1")], check=True)

                # 3. branch restore
                proxy.reset_stats()
                t0 = time.monotonic()
                _, br_rest, _, _ = run_bot_ws(
                    ["branch", "restore", ws_name, "br1", "--from", "c0", "--mnt", mnt_br_rest, "--json"],
                    env_b,
                )
                br_rest_s = round(time.monotonic() - t0, 3)
                st_br_rest = proxy.get_stats()

                br_data_ok = (
                    os.path.exists(os.path.join(mnt_br_rest, "docs/new_br1.txt"))
                    and f"edited-on-{pid}" in open(os.path.join(mnt_br_rest, "docs/shared.txt")).read()
                    and not os.path.exists(os.path.join(mnt_br_rest, "docs/delme.txt"))
                )

                # 4. Stale-writer 412 fencing + --watchdog auto-unmount
                proxy.reset_stats()
                t_ho0 = time.monotonic()
                _, ho_b, _, _ = run_bot_ws(
                    ["handover", ws_name, "--mnt", mnt_b, "--flush-secs", "5", "--mem-gb", "0.125", "--disk-gb", "0.5", "--watchdog", "--json"],
                    env_b,
                )
                ho_s = round(time.monotonic() - t_ho0, 3)

                # Trigger stale write + flush on Bot A
                t_fence0 = time.monotonic()
                try:
                    subprocess.run(
                        [
                            sys.executable, "-c",
                            f"import os, subprocess\n"
                            f"try:\n"
                            f"  f=open({os.path.join(mnt_a, 'stale_write.txt')!r},'w'); f.write('stale'); f.flush(); os.fsync(f.fileno()); f.close()\n"
                            f"except Exception: pass\n"
                            f"subprocess.run([{ZEROFS!r},'flush','-c',{os.path.join(st_a,'workspaces',ws_name,'zerofs.toml')!r}])\n",
                        ],
                        capture_output=True, timeout=15,
                    )
                except subprocess.TimeoutExpired:
                    pass

                # Wait up to 15s for Bot A watchdog to auto-unmount mnt_a
                wd_cleaned = False
                a_status = None
                for _ in range(75):
                    if not is_mounted(mnt_a):
                        st_json = json.load(open(os.path.join(st_a, "workspaces", ws_name, "state.json")))
                        a_status = st_json.get("status")
                        if a_status in ("fenced", "crashed"):
                            wd_cleaned = True
                            break
                    time.sleep(0.2)
                wd_elapsed_s = round(time.monotonic() - t_fence0, 2)
                st_fence = proxy.get_stats()
                got_412 = int(st_fence["status_codes"].get("412", 0))

                # Verify Bot B still writes cleanly
                with open(os.path.join(mnt_b, "bot_b_ok.txt"), "w") as f:
                    f.write("bot-b-alive\n")
                    f.flush()
                    os.fsync(f.fileno())
                b_alive = (open(os.path.join(mnt_b, "bot_b_ok.txt")).read().strip() == "bot-b-alive")

                prof_ok = br_data_ok and wd_cleaned and (not is_mounted(mnt_a)) and (got_412 >= 1) and b_alive
                if not prof_ok:
                    r19_all_ok = False

                r19_profiles[pid] = {
                    "ok": prof_ok,
                    "rtt_ms": prof["rtt_ms"],
                    "branch_create_s": br_create_s,
                    "branch_create_reqs": st_br_create["requests"],
                    "branch_sync_s": br_sync_s,
                    "branch_sync_puts": st_br_sync["by_method"].get("PUT", 0),
                    "branch_restore_s": br_rest_s,
                    "branch_restore_gets": st_br_rest["by_method"].get("GET", 0),
                    "branch_data_and_whiteout_ok": br_data_ok,
                    "handover_s": ho_s,
                    "proxy_412_count": got_412,
                    "watchdog_auto_unmounted": wd_cleaned,
                    "watchdog_status": a_status,
                    "watchdog_elapsed_s": wd_elapsed_s,
                    "bot_b_alive": b_alive,
                }
                print(
                    f"[R19:{pid}] br_create={br_create_s}s br_sync={br_sync_s}s br_restore={br_rest_s}s "
                    f"412={got_412} wd={wd_cleaned}({a_status},{wd_elapsed_s}s) ok={prof_ok}",
                    flush=True,
                )

                # Cleanup mounts for this profile
                subprocess.run(["sudo", "-n", "umount", "-l", mnt_br_rest], capture_output=True)
                run_bot_ws(["unmount", ws_name, "--json"], env_b, check=False)
            finally:
                proxy.close()

        report["results"]["R19"] = {
            "status": "PASS" if r19_all_ok else "FAIL",
            "profiles": r19_profiles,
        }

        # ==================== R20: Live box <-> remote host WAN Probe ====================
        if REMOTE:
            print("[INFO] Running R20 live box <-> remote host WAN probe...", flush=True)
            r20_res = run_r20_remote_probe()
        else:
            r20_res = {"status": "SKIP", "reason": "optional remote probe; enable with --remote"}
        report["results"]["R20"] = r20_res
        print(f"[R20] {json.dumps(r20_res)}", flush=True)

    except Exception as e:
        report["fatal_error"] = str(e)
        report["traceback"] = traceback.format_exc()
        print(f"[FATAL] {e}\n{traceback.format_exc()}", flush=True)
    finally:
        for p in active_proxies:
            try:
                p.close()
            except Exception:
                pass
        force_cleanup_mounts(workdir)
        # Terminate any lingering zerofs/watchdog processes spawned under this workdir (e.g. shared RO checkpoint mounts)
        try:
            for pid_str in os.listdir("/proc"):
                if not pid_str.isdigit():
                    continue
                try:
                    cmdline = open(f"/proc/{pid_str}/cmdline", "rb").read().decode("utf-8", errors="ignore")
                    if workdir in cmdline and int(pid_str) != os.getpid():
                        os.kill(int(pid_str), signal.SIGTERM)
                except Exception:
                    pass
            time.sleep(0.3)
        except Exception:
            pass
        if rclone_p.poll() is None:
            rclone_p.terminate()
            try:
                rclone_p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                rclone_p.kill()
        rclone_log.close()
        _proc.cleanup()
        if os.path.exists(workdir):
            subprocess.run(["sudo", "-n", "rm", "-rf", workdir], capture_output=True)
        if os.path.exists(workdir):
            shutil.rmtree(workdir, ignore_errors=True)

        # Verify clean teardown
        leftover_mounts = []
        try:
            with open("/proc/mounts") as f:
                for line in f:
                    if workdir in line:
                        leftover_mounts.append(line.strip())
        except Exception:
            pass
        report["teardown"] = {
            "workdir_removed": not os.path.exists(workdir),
            "leftover_mounts": len(leftover_mounts),
            "mem_available_end_gib": read_mem_available_gib(),
            "total_elapsed_s": round(time.monotonic() - t_start, 2),
        }
        if REPORT_PATH:
            with open(REPORT_PATH, "w") as f:
                json.dump(report, f, indent=2)
            print(f"[DONE] Report saved to {REPORT_PATH} in {report['teardown']['total_elapsed_s']}s, MemAvail={report['teardown']['mem_available_end_gib']} GiB", flush=True)

    statuses = [
        v.get("status", "FAIL") for k, v in report["results"].items()
        if not (k == "R20" and not REMOTE and v.get("status") == "SKIP")
    ]
    expected = {"R17"} if LOCAL_ONLY else {"R17", "R18", "R19", "R20"}
    complete = expected.issubset(report["results"])
    clean = (report["teardown"]["workdir_removed"] and report["teardown"]["leftover_mounts"] == 0)
    return 0 if complete and clean and all(s.startswith("PASS") for s in statuses) and "fatal_error" not in report else 1


if __name__ == "__main__":
    args = parse_args()
    LOCAL_ONLY = args.local_only
    REMOTE = args.remote
    REPORT_PATH = args.report
    with _proc.session():
        sys.exit(main())
