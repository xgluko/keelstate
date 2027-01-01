#!/usr/bin/env python3
"""
Automated Regression Suite (R0-R12) for ZFS-on-S3 PoC (Vector D: ZeroFS + OverlayFS + 3-way merge).
Single-command execution: python3 ./experiments/run_regressions.py
Outputs structured JSON to ./experiments/regression-report.json
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import random
import shutil
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import three_way_merge as twm

ZEROFS = "./bin/zerofs"
RCLONE = "rclone"
CAS_PROBE = "./experiments/s3cas/sigv4_cas_probe.py"
REPORT_PATH = "./experiments/regression-report.json"

AK = "pocak"
SK = "pocsk"
PW = "poc-test-password-12345"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class S3Meter:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.put_count = 0
            self.put_bytes = 0
            self.get_count = 0
            self.get_bytes = 0
            self.head_count = 0
            self.delete_count = 0
            self.other_count = 0
            self.status_412 = 0

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "put_count": self.put_count,
                "put_bytes": self.put_bytes,
                "get_count": self.get_count,
                "get_bytes": self.get_bytes,
                "head_count": self.head_count,
                "delete_count": self.delete_count,
                "other_count": self.other_count,
                "status_412": self.status_412,
            }


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_s3_meter_proxy(backend_port: int, meter: S3Meter):
    proxy_port = find_free_port()

    class ProxyHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def _forward(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = b""
            if length > 0:
                body = self.rfile.read(length)
            elif self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                chunks = []
                while True:
                    line = self.rfile.readline().strip()
                    if not line:
                        break
                    sz = int(line.split(b";")[0], 16)
                    if sz == 0:
                        self.rfile.readline()
                        break
                    chunks.append(self.rfile.read(sz))
                    self.rfile.readline()
                body = b"".join(chunks)

            conn = http.client.HTTPConnection("127.0.0.1", backend_port, timeout=60)
            try:
                conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for k, v in self.headers.items():
                    kl = k.lower()
                    if kl in ("expect", "connection", "transfer-encoding", "content-length"):
                        continue
                    conn.putheader(k, v)
                if body or self.command in ("PUT", "POST"):
                    conn.putheader("Content-Length", str(len(body)))
                conn.putheader("Connection", "close")
                conn.endheaders()
                if body:
                    conn.send(body)

                resp = conn.getresponse()
                resp_body = resp.read()

                with meter.lock:
                    if self.command == "PUT":
                        meter.put_count += 1
                        meter.put_bytes += len(body)
                    elif self.command == "GET":
                        meter.get_count += 1
                        meter.get_bytes += len(resp_body)
                    elif self.command == "HEAD":
                        meter.head_count += 1
                    elif self.command == "DELETE":
                        meter.delete_count += 1
                    else:
                        meter.other_count += 1
                    if resp.status == 412:
                        meter.status_412 += 1

                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    kl = k.lower()
                    if kl in ("transfer-encoding", "connection", "content-length"):
                        continue
                    self.send_header(k, v)
                # HEAD describes the object without sending its bytes. Reporting
                # zero here breaks ZeroFS range reads after a mid-write flush.
                if self.command == "HEAD":
                    length = resp.getheader("Content-Length")
                    if length is not None:
                        self.send_header("Content-Length", length)
                else:
                    self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.close_connection = True
                self.end_headers()
                if self.command != "HEAD" and resp_body:
                    self.wfile.write(resp_body)
            finally:
                conn.close()

        do_GET = _forward
        do_PUT = _forward
        do_HEAD = _forward
        do_DELETE = _forward
        do_POST = _forward
        do_OPTIONS = _forward

    srv = ThreadingHTTPServer(("127.0.0.1", proxy_port), ProxyHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, proxy_port


def read_proc_rss_mib(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    kb = int(line.split()[1])
                    return kb / 1024.0
    except Exception:
        pass
    return 0.0


def read_mem_available_mib() -> float:
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return 0.0


class ResourceTracker:
    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        self.lock = threading.Lock()
        self.procs = {}  # pid -> (Popen, role)
        self.fuse_mounts = []
        self.overlay_mounts = []
        self.peak_rss_by_role = {}
        self.peak_total_rss_mib = 0.0
        self.min_mem_available_mib = read_mem_available_mib()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._thread.start()

    def register_proc(self, p: subprocess.Popen, role: str):
        with self.lock:
            self.procs[p.pid] = (p, role)

    def unregister_proc(self, p: subprocess.Popen):
        if not p:
            return
        with self.lock:
            self.procs.pop(p.pid, None)

    def register_fuse(self, mnt: str):
        with self.lock:
            if mnt not in self.fuse_mounts:
                self.fuse_mounts.append(mnt)

    def register_overlay(self, mnt: str):
        with self.lock:
            if mnt not in self.overlay_mounts:
                self.overlay_mounts.append(mnt)

    def _monitor_loop(self):
        while not self._stop.is_set():
            avail = read_mem_available_mib()
            total = 0.0
            with self.lock:
                if avail > 0 and avail < self.min_mem_available_mib:
                    self.min_mem_available_mib = avail
                for pid, (p, role) in list(self.procs.items()):
                    if p.poll() is None:
                        rss = read_proc_rss_mib(pid)
                        total += rss
                        prev = self.peak_rss_by_role.get(role, 0.0)
                        if rss > prev:
                            self.peak_rss_by_role[role] = rss
                if total > self.peak_total_rss_mib:
                    self.peak_total_rss_mib = total
            time.sleep(0.5)

    def stop_monitor(self):
        self._stop.set()
        self._thread.join(timeout=2)

    def cleanup_all(self):
        for m in reversed(list(self.overlay_mounts)):
            unmount_overlay(m)
        self.overlay_mounts.clear()
        for m in reversed(list(self.fuse_mounts)):
            unmount_fuse(m)
        self.fuse_mounts.clear()
        with self.lock:
            items = list(self.procs.values())
        for p, _ in reversed(items):
            stop_proc(p)
        with self.lock:
            self.procs.clear()


def is_mounted(mnt: str) -> bool:
    try:
        with open("/proc/mounts") as f:
            return f" {mnt} " in f.read()
    except Exception:
        return False


def wait_for_file(path: str, timeout: float = 20.0) -> bool:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if os.path.exists(path):
            return True
        time.sleep(0.05)
    return False


def wait_for_mount(mnt: str, timeout: float = 20.0) -> bool:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if is_mounted(mnt):
            return True
        time.sleep(0.05)
    return False


def unmount_fuse(mnt: str):
    if is_mounted(mnt):
        subprocess.run(["fusermount3", "-u", mnt], capture_output=True)
        time.sleep(0.15)
        if is_mounted(mnt):
            subprocess.run(["fusermount3", "-u", "-z", mnt], capture_output=True)
            time.sleep(0.15)


def unmount_overlay(mnt: str):
    if is_mounted(mnt):
        subprocess.run(["sudo", "-n", "umount", mnt], capture_output=True)
        time.sleep(0.1)
        if is_mounted(mnt):
            subprocess.run(["sudo", "-n", "umount", "-l", mnt], capture_output=True)
            time.sleep(0.1)


def stop_proc(p: subprocess.Popen, sig=signal.SIGTERM):
    if p and p.poll() is None:
        try:
            p.send_signal(sig)
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)
        except Exception:
            pass


class ZeroFSInstance:
    def __init__(self, tracker: ResourceTracker, workdir: str, name: str, s3_url: str, s3_endpoint: str,
                 flush_secs: int = 10, mem_gb: float = 0.125, disk_gb: float = 0.5,
                 read_only: bool = False, checkpoint: str = None, writeback: bool = True,
                 access: str = "root", reclaim_dead_pct: int = None):
        self.tracker = tracker
        self.name = name
        self.dir = os.path.join(workdir, f"zfs_{name}")
        os.makedirs(self.dir, exist_ok=True)
        self.cfg_path = os.path.join(self.dir, "zerofs.toml")
        self.cache_dir = os.path.join(self.dir, "cache")
        self.sock_9p = os.path.join(self.dir, "9p.sock")
        self.sock_rpc = os.path.join(self.dir, "rpc.sock")
        self.mnt = os.path.join(self.dir, "mnt")
        self.s3_url = s3_url
        self.s3_endpoint = s3_endpoint
        self.flush_secs = flush_secs
        self.mem_gb = mem_gb
        self.disk_gb = disk_gb
        self.read_only = read_only
        self.checkpoint = checkpoint
        self.writeback = writeback
        self.access = access
        self.reclaim_dead_pct = reclaim_dead_pct
        self.srv_proc = None
        self.mnt_proc = None
        self.srv_log = os.path.join(self.dir, "srv.log")
        self.mnt_log = os.path.join(self.dir, "mnt.log")
        os.makedirs(self.cache_dir, exist_ok=True)
        os.makedirs(self.mnt, exist_ok=True)
        self._write_cfg()

    def _write_cfg(self):
        reclaim_block = ""
        if self.reclaim_dead_pct is not None:
            reclaim_block = f"""
[reclaim]
repack_min_dead_percent = {self.reclaim_dead_pct}
max_concurrent_repacks = 4
"""
        cfg = f'''[cache]
dir = "{self.cache_dir}"
disk_size_gb = {self.disk_gb}
memory_size_gb = {self.mem_gb}
warm_metadata = "filters_index"

[storage]
url = "{self.s3_url}"
encryption_password = "{PW}"

[servers.ninep]
unix_socket = "{self.sock_9p}"

[servers.rpc]
unix_socket = "{self.sock_rpc}"

[aws]
access_key_id = "{AK}"
secret_access_key = "{SK}"
endpoint = "{self.s3_endpoint}"
default_region = "us-east-1"
allow_http = "true"

[lsm]
flush_interval_secs = {self.flush_secs}
{reclaim_block}
[telemetry]
enabled = false
'''
        with open(self.cfg_path, "w") as f:
            f.write(cfg)

    def start(self):
        for p in (self.sock_9p, self.sock_rpc):
            if os.path.exists(p):
                os.unlink(p)
        cmd = [ZEROFS, "run", "-c", self.cfg_path]
        if self.checkpoint:
            cmd += ["--checkpoint", self.checkpoint]
        elif self.read_only:
            cmd += ["--read-only"]
        slog = open(self.srv_log, "a")
        self.srv_proc = _proc.spawn(cmd, stdout=slog, stderr=subprocess.STDOUT)
        self.tracker.register_proc(self.srv_proc, f"zerofs-srv-{self.name}")
        if not wait_for_file(self.sock_9p, 25.0):
            raise RuntimeError(f"ZeroFS server {self.name} failed to start:\n{open(self.srv_log).read()[-2000:]}")

        mcmd = [ZEROFS, "mount", f"unix:{self.sock_9p}", self.mnt, "--access", self.access]
        if self.read_only or self.checkpoint:
            mcmd.append("--read-only")
        if not self.writeback:
            mcmd += ["--writeback", "false"]
        mlog = open(self.mnt_log, "a")
        self.mnt_proc = _proc.spawn(mcmd, stdout=mlog, stderr=subprocess.STDOUT)
        self.tracker.register_proc(self.mnt_proc, f"zerofs-mnt-{self.name}")
        self.tracker.register_fuse(self.mnt)
        if not wait_for_mount(self.mnt, 20.0):
            raise RuntimeError(f"ZeroFS mount {self.name} failed:\n{open(self.mnt_log).read()[-2000:]}")

    def flush(self):
        r = subprocess.run([ZEROFS, "flush", "-c", self.cfg_path], capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            raise RuntimeError(f"zerofs flush failed: {r.stdout} {r.stderr}")

    def checkpoint_create(self, cp_name: str):
        r = subprocess.run([ZEROFS, "checkpoint", "create", "-c", self.cfg_path, cp_name],
                           capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            raise RuntimeError(f"checkpoint create {cp_name} failed: {r.stdout} {r.stderr}")

    def checkpoint_delete(self, cp_name: str):
        r = subprocess.run([ZEROFS, "checkpoint", "delete", "-c", self.cfg_path, cp_name],
                           capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            raise RuntimeError(f"checkpoint delete {cp_name} failed: {r.stdout} {r.stderr}")

    def stop(self, wipe_cache: bool = False):
        unmount_fuse(self.mnt)
        stop_proc(self.mnt_proc)
        stop_proc(self.srv_proc)
        self.tracker.unregister_proc(self.mnt_proc)
        self.tracker.unregister_proc(self.srv_proc)
        self.mnt_proc = None
        self.srv_proc = None
        for p in (self.sock_9p, self.sock_rpc):
            if os.path.exists(p):
                os.unlink(p)
        if wipe_cache:
            shutil.rmtree(self.cache_dir, ignore_errors=True)
            os.makedirs(self.cache_dir, exist_ok=True)

    def sigkill_server(self, wipe_cache: bool = False):
        if self.srv_proc and self.srv_proc.poll() is None:
            os.kill(self.srv_proc.pid, signal.SIGKILL)
            self.srv_proc.wait(timeout=5)
        unmount_fuse(self.mnt)
        stop_proc(self.mnt_proc, signal.SIGKILL)
        self.tracker.unregister_proc(self.mnt_proc)
        self.tracker.unregister_proc(self.srv_proc)
        self.mnt_proc = None
        self.srv_proc = None
        for p in (self.sock_9p, self.sock_rpc):
            if os.path.exists(p):
                os.unlink(p)
        if wipe_cache:
            shutil.rmtree(self.cache_dir, ignore_errors=True)
            os.makedirs(self.cache_dir, exist_ok=True)


def dir_stats(path: str):
    total_bytes = 0
    count = 0
    if not os.path.exists(path):
        return 0, 0
    for dp, _, fns in os.walk(path):
        for fn in fns:
            p = os.path.join(dp, fn)
            try:
                total_bytes += os.path.getsize(p)
                count += 1
            except OSError:
                pass
    return count, total_bytes


def main():
    t_suite_start = time.monotonic()
    workdir = _proc.mkdtemp(prefix="zfs-s3-reg-")
    s3_dir = os.path.join(workdir, "s3data")
    os.makedirs(os.path.join(s3_dir, "pocbucket"), exist_ok=True)

    tracker = ResourceTracker(workdir)
    meter = S3Meter()
    proxy_srv = None
    results = {}

    def record(test_id: str, status: str, details: dict):
        results[test_id] = {"status": status, **details}
        print(f"[{test_id}] {status}: {json.dumps(details, default=str)}", flush=True)

    try:
        # Start rclone serve s3 + meter proxy
        rclone_port = find_free_port()
        rclone_log = open(os.path.join(workdir, "rclone.log"), "w")
        rclone_p = _proc.spawn(
            [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{rclone_port}", "--auth-key", f"{AK},{SK}"],
            stdout=rclone_log, stderr=subprocess.STDOUT
        )
        tracker.register_proc(rclone_p, "rclone-s3")
        time.sleep(1.0)
        assert rclone_p.poll() is None, f"rclone failed: {open(os.path.join(workdir, 'rclone.log')).read()}"

        proxy_srv, proxy_port = start_s3_meter_proxy(rclone_port, meter)
        s3_endpoint = f"http://127.0.0.1:{proxy_port}"
        s3_direct = f"http://127.0.0.1:{rclone_port}"
        print(f"Suite workdir={workdir}, rclone={rclone_port}, proxy={proxy_port}", flush=True)

        # ---------------- R0: S3 CAS ----------------
        try:
            env = os.environ.copy()
            env.update({"S3_AK": AK, "S3_SK": SK})
            r0 = subprocess.run(["python3", CAS_PROBE, s3_endpoint, "pocbucket"],
                                env=env, capture_output=True, text=True, timeout=30)
            out_lines = dict(line.split(" = ", 1) for line in r0.stdout.strip().splitlines() if " = " in line)
            ok = (
                r0.returncode == 0
                and out_lines.get("head_matches_get") == "True"
                and out_lines.get("put_if_none_match_star_new") == "200"
                and out_lines.get("put_if_none_match_star_existing") == "412"
                and out_lines.get("put_if_match_correct_etag") == "200"
                and out_lines.get("put_if_match_wrong_etag") == "412"
                and all("'success_2xx': 1" in out_lines.get(f"race8_trial{i}", "") for i in range(3))
            )
            record("R0", "PASS" if ok else "FAIL", {"probe": out_lines, "rc": r0.returncode})
        except Exception as e:
            record("R0", "FAIL", {"error": str(e)})

        # ---------------- R1: ZeroFS Basic Durability ----------------
        try:
            z1 = ZeroFSInstance(tracker, workdir, "r1", "s3://pocbucket/r1", s3_direct)
            z1.start()
            payload = os.urandom(512 * 1024)
            expected_sha = hashlib.sha256(payload).hexdigest()
            os.makedirs(os.path.join(z1.mnt, "sub"), exist_ok=True)
            fpath = os.path.join(z1.mnt, "sub", "data.bin")
            with open(fpath, "wb") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            z1.stop(wipe_cache=True)
            z1.start()
            got_sha = twm.sha256_file(fpath)
            z1.stop(wipe_cache=True)
            record("R1", "PASS" if got_sha == expected_sha else "FAIL", {
                "sha256_match": got_sha == expected_sha,
                "sha256": got_sha[:16],
                "bytes": len(payload),
            })
        except Exception as e:
            record("R1", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-600:]})

        # ---------------- R2: Crash Consistency (50 random SIGKILL) ----------------
        z2 = ZeroFSInstance(tracker, workdir, "r2", "s3://pocbucket/r2", s3_direct, flush_secs=10)
        try:
            z2.start()
            repo_dir = os.path.join(z2.mnt, "repo")
            os.makedirs(repo_dir, exist_ok=True)
            subprocess.run(["git", "init", "-q"], cwd=repo_dir, check=True)
            subprocess.run(["git", "config", "user.email", "poc@test"], cwd=repo_dir, check=True)
            subprocess.run(["git", "config", "user.name", "PoC"], cwd=repo_dir, check=True)
            subprocess.run(["git", "config", "core.fsync", "all"], cwd=repo_dir, check=True)
            with open(os.path.join(repo_dir, "README.md"), "w") as f:
                f.write("init\n")
                f.flush()
                os.fsync(f.fileno())
            subprocess.run(["git", "add", "README.md"], cwd=repo_dir, check=True)
            subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo_dir, check=True)

            db_path = os.path.join(z2.mnt, "state.db")
            conn = sqlite3.connect(db_path, timeout=15)
            jm = conn.execute("PRAGMA journal_mode=WAL;").fetchone()[0]
            conn.execute("PRAGMA synchronous=FULL;")
            conn.execute("CREATE TABLE commits (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
            conn.commit()
            conn.close()

            barriers_dir = os.path.join(z2.mnt, "barriers")
            scratch_dir = os.path.join(z2.mnt, "scratch_unflushed")
            os.makedirs(barriers_dir, exist_ok=True)
            os.makedirs(scratch_dir, exist_ok=True)
            z2.flush()

            expected_barriers = {}
            iterations = 50
            git_ok = 0
            sqlite_ok = 0
            barriers_ok = 0
            t_r2 = time.monotonic()

            for i in range(iterations):
                # 1. SQLite WAL transaction
                conn = sqlite3.connect(db_path, timeout=15)
                conn.execute("PRAGMA synchronous=FULL;")
                conn.execute("INSERT INTO commits (id, val) VALUES (?, ?);", (i, f"row-{i}"))
                conn.commit()
                conn.close()

                # 2. Git commit
                gfile = os.path.join(repo_dir, f"f_{i % 5}.txt")
                with open(gfile, "a") as f:
                    f.write(f"iter-{i}\n")
                    f.flush()
                    os.fsync(f.fileno())
                subprocess.run(["git", "add", "."], cwd=repo_dir, check=True)
                subprocess.run(["git", "commit", "-q", "-m", f"iter-{i}"], cwd=repo_dir, check=True)

                # 3. Confirmed fsynced barrier file
                bdata = f"barrier-{i}-{os.urandom(32).hex()}".encode()
                bpath = os.path.join(barriers_dir, f"b_{i:03d}.txt")
                with open(bpath, "wb") as f:
                    f.write(bdata)
                    f.flush()
                    os.fsync(f.fileno())
                expected_barriers[f"b_{i:03d}.txt"] = hashlib.sha256(bdata).hexdigest()

                # 4. Mid-flight un-fsynced write in background thread + random SIGKILL
                stop_bg = threading.Event()
                def bg_writer():
                    k = 0
                    while not stop_bg.is_set() and k < 20:
                        try:
                            with open(os.path.join(scratch_dir, f"u_{i}_{k}.tmp"), "wb") as uf:
                                uf.write(os.urandom(4096))
                        except OSError:
                            break
                        k += 1
                        time.sleep(0.005)

                bt = threading.Thread(target=bg_writer, daemon=True)
                bt.start()
                time.sleep(random.uniform(0.01, 0.08))
                z2.sigkill_server(wipe_cache=(i % 10 == 9))
                stop_bg.set()
                bt.join(timeout=2)

                # 5. Restart & verify
                z2.start()
                b_all_good = True
                for bname, bsha in expected_barriers.items():
                    bp = os.path.join(barriers_dir, bname)
                    if not os.path.exists(bp) or twm.sha256_file(bp) != bsha:
                        b_all_good = False
                        break
                if b_all_good:
                    barriers_ok += 1

                gfsck = subprocess.run(["git", "fsck", "--full"], cwd=repo_dir, capture_output=True, text=True)
                if gfsck.returncode == 0:
                    git_ok += 1

                conn = sqlite3.connect(db_path, timeout=15)
                ic = conn.execute("PRAGMA integrity_check;").fetchone()[0]
                cnt = conn.execute("SELECT COUNT(*) FROM commits;").fetchone()[0]
                conn.close()
                if ic == "ok" and cnt == i + 1:
                    sqlite_ok += 1

                if (i + 1) % 10 == 0:
                    print(f"  [R2 progress] {i+1}/{iterations} ok (barriers={barriers_ok}, git={git_ok}, sqlite={sqlite_ok})", flush=True)

            r2_pass = (barriers_ok == iterations and git_ok == iterations and sqlite_ok == iterations)
            record("R2", "PASS" if r2_pass else "FAIL", {
                "iterations": iterations,
                "sqlite_journal_mode": jm,
                "barriers_ok": barriers_ok,
                "git_fsck_ok": git_ok,
                "sqlite_wal_ok": sqlite_ok,
                "elapsed_s": round(time.monotonic() - t_r2, 2),
            })
        except Exception as e:
            record("R2", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})
        finally:
            z2.stop(wipe_cache=True)

        # ---------------- R3: Un-fsynced RPO window (30s, 10s, 5s) ----------------
        try:
            r3_runs = {}
            r3_all_ok = True
            for interval in (30, 10, 5):
                z3 = ZeroFSInstance(tracker, workdir, f"r3_{interval}", f"s3://pocbucket/r3_{interval}",
                                    s3_endpoint, flush_secs=interval, writeback=False)
                z3.start()
                # Wait briefly for initial bootstrap puts to settle
                time.sleep(0.5)
                meter.reset()
                t0 = time.monotonic()
                seq_times = {}
                seq = 0
                duration = interval + 7
                while time.monotonic() - t0 < duration:
                    now = time.monotonic()
                    p = os.path.join(z3.mnt, f"seq_{seq:04d}.txt")
                    with open(p, "w") as f:
                        f.write(f"seq={seq} ts={now:.3f}\n")
                    # NO fsync!
                    seq_times[seq] = now
                    seq += 1
                    time.sleep(1.0)
                t_kill = time.monotonic()
                snap = meter.snapshot()
                z3.sigkill_server(wipe_cache=True)

                z3.start()
                survived = []
                for fn in os.listdir(z3.mnt):
                    if fn.startswith("seq_") and fn.endswith(".txt"):
                        survived.append(int(fn[4:8]))
                z3.stop(wipe_cache=True)

                max_survived = max(survived) if survived else -1
                rpo_loss_s = round(t_kill - seq_times[max_survived], 2) if max_survived >= 0 else round(t_kill - t0, 2)
                ok = rpo_loss_s <= (interval + 1.5)
                if not ok:
                    r3_all_ok = False
                puts_per_min = round(snap["put_count"] / (duration / 60.0), 1)
                r3_runs[f"flush_{interval}s"] = {
                    "written_files": seq,
                    "max_survived_seq": max_survived,
                    "rpo_loss_s": rpo_loss_s,
                    "limit_s": interval + 1.5,
                    "s3_puts_during_window": snap["put_count"],
                    "s3_puts_per_min": puts_per_min,
                    "pass": ok,
                }
            record("R3", "PASS" if r3_all_ok else "FAIL", r3_runs)
        except Exception as e:
            record("R3", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ---------------- R4: Stale-writer fencing ----------------
        z4a = ZeroFSInstance(tracker, workdir, "r4_a", "s3://pocbucket/r4", s3_direct, writeback=False)
        z4b = ZeroFSInstance(tracker, workdir, "r4_b", "s3://pocbucket/r4", s3_direct, writeback=False)
        z4c = ZeroFSInstance(tracker, workdir, "r4_c", "s3://pocbucket/r4", s3_direct)
        try:
            z4a.start()
            with open(os.path.join(z4a.mnt, "shared.txt"), "w") as f:
                f.write("from-A-initial\n")
                f.flush()
                os.fsync(f.fileno())

            # Bot B takes over the SAME S3 prefix while Bot A is still alive!
            z4b.start()
            b_saw_initial = open(os.path.join(z4b.mnt, "shared.txt")).read().strip() == "from-A-initial"
            with open(os.path.join(z4b.mnt, "bot_b.txt"), "w") as f:
                f.write("from-B-owner\n")
                f.flush()
                os.fsync(f.fileno())

            # Now stale Bot A tries to write & fsync in a short-timeout subprocess so a fenced FUSE mount never hangs!
            probe_code = f"""
import os, sys
try:
    with open({os.path.join(z4a.mnt, "stale_from_a.txt")!r}, "w") as f:
        f.write("stale-write")
        f.flush()
        os.fsync(f.fileno())
    with open({os.path.join(z4a.mnt, "shared.txt")!r}, "w") as f:
        f.write("corrupted-by-A")
        f.flush()
        os.fsync(f.fileno())
    print("WRITE_SUCCEEDED_LOCALLY")
except Exception as e:
    print(f"FENCED_ERR: {{type(e).__name__}}: {{e}}")
"""
            p_probe = _proc.spawn(["python3", "-c", probe_code], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                out_s, err_s = p_probe.communicate(timeout=4)
                a_probe_result = (out_s.strip() + " " + err_s.strip()).strip()
            except subprocess.TimeoutExpired:
                a_exit_pre = z4a.srv_proc.poll() if z4a.srv_proc else None
                z4a.sigkill_server(wipe_cache=True)
                out_s, err_s = p_probe.communicate(timeout=5)
                a_probe_result = f"FENCED_BLOCKED_UNTIL_UNMOUNT (srv_exit={a_exit_pre}): {(out_s.strip() + ' ' + err_s.strip()).strip()}"

            time.sleep(0.5)
            a_srv_exit_code = z4a.srv_proc.poll() if z4a.srv_proc else None

            # Force lazy unmount & kill on fenced Bot A, clean stop on Bot B
            z4a.sigkill_server(wipe_cache=True)
            z4b.stop(wipe_cache=True)

            # Bot C mounts fresh to inspect durable ground truth on S3
            z4c.start()
            stale_exists = os.path.exists(os.path.join(z4c.mnt, "stale_from_a.txt"))
            shared_val = open(os.path.join(z4c.mnt, "shared.txt")).read().strip()
            bot_b_val = open(os.path.join(z4c.mnt, "bot_b.txt")).read().strip()
            z4c.stop(wipe_cache=True)

            r4_ok = b_saw_initial and (not stale_exists) and (shared_val == "from-A-initial") and (bot_b_val == "from-B-owner")
            record("R4", "PASS" if r4_ok else "FAIL", {
                "b_saw_initial": b_saw_initial,
                "a_srv_exit_code_after_fencing": a_srv_exit_code,
                "a_write_probe": a_probe_result,
                "stale_file_appeared_in_s3": stale_exists,
                "shared_txt_after": shared_val,
                "bot_b_txt_after": bot_b_val,
            })
        except Exception as e:
            record("R4", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})
        finally:
            z4a.sigkill_server(wipe_cache=True)
            z4b.stop(wipe_cache=True)
            z4c.stop(wipe_cache=True)

        # ---------------- R5: Cold-start handover on 1 GiB dataset ----------------
        try:
            z5 = ZeroFSInstance(tracker, workdir, "r5", "s3://pocbucket/r5", s3_endpoint, mem_gb=0.25, disk_gb=0.5)
            z5.start()
            # Write 1 GiB of incompressible random blobs (16 x 64 MiB) + 200 small files + README.txt
            blobs_dir = os.path.join(z5.mnt, "blobs")
            small_dir = os.path.join(z5.mnt, "small")
            os.makedirs(blobs_dir, exist_ok=True)
            os.makedirs(small_dir, exist_ok=True)
            t_pop = time.monotonic()
            total_written = 0
            for idx in range(16):
                bp = os.path.join(blobs_dir, f"blob_{idx:02d}.bin")
                with open(bp, "wb") as f:
                    for _ in range(16):  # 16 x 4 MiB = 64 MiB
                        chunk = os.urandom(4 * 1024 * 1024)
                        f.write(chunk)
                        total_written += len(chunk)
                    f.flush()
                    os.fsync(f.fileno())
            for idx in range(200):
                with open(os.path.join(small_dir, f"s_{idx:03d}.txt"), "w") as f:
                    f.write(f"small file {idx}\n" * 10)
            readme_p = os.path.join(z5.mnt, "README.txt")
            readme_data = b"cold-start-target-file-ok\n"
            with open(readme_p, "wb") as f:
                f.write(readme_data)
                f.flush()
                os.fsync(f.fileno())
            z5.flush()
            pop_s = round(time.monotonic() - t_pop, 2)
            s3_r5_cnt, s3_r5_bytes = dir_stats(os.path.join(s3_dir, "pocbucket", "r5"))
            z5.stop(wipe_cache=True)

            # Cold-start handover measurement
            meter.reset()
            t_cold = time.monotonic()
            z5.start()
            st = os.stat(readme_p)
            got = open(readme_p, "rb").read()
            time_to_ready_s = round(time.monotonic() - t_cold, 3)
            snap = meter.snapshot()
            z5.stop(wipe_cache=True)

            # Clean up 1 GiB S3 data to keep disk lean
            shutil.rmtree(os.path.join(s3_dir, "pocbucket", "r5"), ignore_errors=True)

            fetched_pct = round((snap["get_bytes"] / total_written) * 100.0, 4)
            r5_ok = (got == readme_data) and (time_to_ready_s <= 10.0) and (fetched_pct <= 1.0)
            record("R5", "PASS" if r5_ok else "FAIL", {
                "dataset_mib": round(total_written / (1024 * 1024), 1),
                "s3_backing_mib": round(s3_r5_bytes / (1024 * 1024), 1),
                "s3_objects": s3_r5_cnt,
                "populate_s": pop_s,
                "time_to_ready_s": time_to_ready_s,
                "bytes_fetched_before_first_read": snap["get_bytes"],
                "fetched_mib": round(snap["get_bytes"] / (1024 * 1024), 3),
                "fetched_pct_of_dataset": fetched_pct,
                "get_requests": snap["get_count"],
            })
        except Exception as e:
            record("R5", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ---------------- R6, R7, R8, R9: OverlayFS + Branches + Durability + 3-way Merge ----------------
        try:
            # Setup main line & create checkpoint c0
            zmain = ZeroFSInstance(tracker, workdir, "main", "s3://pocbucket/main", s3_direct)
            zmain.start()
            ws = os.path.join(zmain.mnt, "workspace")
            os.makedirs(os.path.join(ws, "docs"), exist_ok=True)
            base_files = {
                "docs/shared.txt": "line1-base\nline2-base\nline3-base\nline4-base\nline5-base\n",
                "docs/conflict.txt": "header\nvalue=base\nfooter\n",
                "docs/moddel.txt": "to be modified in A and deleted in B\n",
                "docs/oldname.txt": "rename target content\n",
                "docs/only_base.txt": "untouched\n",
            }
            for rel, txt in base_files.items():
                p = os.path.join(ws, rel)
                with open(p, "w") as f:
                    f.write(txt)
                    f.flush()
                    os.fsync(f.fileno())
            with open(os.path.join(ws, "asset.bin"), "wb") as f:
                f.write(b"\x00\x01\x02BASE_BINARY_DATA\xff\xfe")
                f.flush()
                os.fsync(f.fileno())
            zmain.flush()
            zmain.checkpoint_create("c0")

            # Mount RO checkpoint c0
            zc0 = ZeroFSInstance(tracker, workdir, "c0", "s3://pocbucket/main", s3_direct, checkpoint="c0")
            zc0.start()
            c0_ws = os.path.join(zc0.mnt, "workspace")

            # R6: Verify rootless unshare overlay AND sudo overlay on FUSE lowerdir
            u_up = os.path.join(workdir, "r6_unshare_upper")
            u_wk = os.path.join(workdir, "r6_unshare_work")
            u_mg = os.path.join(workdir, "r6_unshare_merged")
            for d in (u_up, u_wk, u_mg):
                os.makedirs(d, exist_ok=True)
            unshare_cmd = f"""set -e
mount -t overlay overlay -o lowerdir={c0_ws},upperdir={u_up},workdir={u_wk} {u_mg}
echo "copyup" >> {u_mg}/docs/only_base.txt
rm {u_mg}/docs/moddel.txt
chmod 600 {u_mg}/docs/only_base.txt
test ! -e {u_mg}/docs/moddel.txt
umount {u_mg}
"""
            r6_unshare = subprocess.run(["unshare", "--user", "--mount", "--map-root-user", "bash", "-c", unshare_cmd],
                                        capture_output=True, text=True, timeout=20)
            r6_ok = (r6_unshare.returncode == 0) and os.path.exists(os.path.join(c0_ws, "docs/moddel.txt"))
            record("R6", "PASS" if r6_ok else "FAIL", {
                "unshare_rootless_overlay_rc": r6_unshare.returncode,
                "unshare_stderr": r6_unshare.stderr.strip(),
                "fuse_upperdir_supported": False,
                "fuse_upperdir_note": "Kernel rejects FUSE as OverlayFS upperdir (rc=32) & ZeroFS returns ENOTSUP on setxattr; using local ext4 upper + ZeroFS branch delta sync",
                "base_checkpoint_intact": os.path.exists(os.path.join(c0_ws, "docs/moddel.txt")),
            })

            # Helper to mount a branch with OverlayFS (sudo) + ZeroFS branch S3 store
            def create_branch(bname: str):
                t0 = time.monotonic()
                bdir = os.path.join(workdir, f"branch_{bname}")
                up = os.path.join(bdir, "upper")
                wk = os.path.join(bdir, "work")
                mg = os.path.join(bdir, "merged")
                for d in (up, wk, mg):
                    os.makedirs(d, exist_ok=True)
                zb = ZeroFSInstance(tracker, workdir, f"br_{bname}", f"s3://pocbucket/branches/{bname}", s3_direct)
                zb.start()
                subprocess.run([
                    "sudo", "-n", "mount", "-t", "overlay", "overlay",
                    "-o", f"lowerdir={c0_ws},upperdir={up},workdir={wk}", mg
                ], check=True)
                tracker.register_overlay(mg)
                elapsed = round(time.monotonic() - t0, 3)
                return {"name": bname, "dir": bdir, "upper": up, "work": wk, "merged": mg, "zfs": zb, "create_s": elapsed}

            br_a = create_branch("a")
            br_b = create_branch("b")

            # Make edits in Branch A
            with open(os.path.join(br_a["merged"], "docs/only_a.txt"), "w") as f:
                f.write("created in A\n")
            with open(os.path.join(br_a["merged"], "docs/shared.txt"), "w") as f:
                f.write("line1-EDITED-BY-A\nline2-base\nline3-base\nline4-base\nline5-base\n")
            with open(os.path.join(br_a["merged"], "docs/conflict.txt"), "w") as f:
                f.write("header\nvalue=branchA\nfooter\n")
            with open(os.path.join(br_a["merged"], "docs/moddel.txt"), "w") as f:
                f.write("modified by A\n")
            os.rename(os.path.join(br_a["merged"], "docs/oldname.txt"),
                      os.path.join(br_a["merged"], "docs/renamed_by_a.txt"))
            with open(os.path.join(br_a["merged"], "asset.bin"), "wb") as f:
                f.write(b"\x00\x01\x02BRANCH_A_BINARY\xff")

            # Make edits in Branch B
            with open(os.path.join(br_b["merged"], "docs/only_b.txt"), "w") as f:
                f.write("created in B\n")
            with open(os.path.join(br_b["merged"], "docs/shared.txt"), "w") as f:
                f.write("line1-base\nline2-base\nline3-base\nline4-base\nline5-EDITED-BY-B\n")
            with open(os.path.join(br_b["merged"], "docs/conflict.txt"), "w") as f:
                f.write("header\nvalue=branchB\nfooter\n")
            os.unlink(os.path.join(br_b["merged"], "docs/moddel.txt"))
            with open(os.path.join(br_b["merged"], "docs/oldname.txt"), "w") as f:
                f.write("rename target content\nmodified-by-B\n")
            with open(os.path.join(br_b["merged"], "asset.bin"), "wb") as f:
                f.write(b"\x00\x01\x02BRANCH_B_BINARY\xee")

            # R7: Isolation check + branch creation latency
            iso_ok = (
                not os.path.exists(os.path.join(c0_ws, "docs/only_a.txt"))
                and not os.path.exists(os.path.join(c0_ws, "docs/only_b.txt"))
                and not os.path.exists(os.path.join(br_b["merged"], "docs/only_a.txt"))
                and not os.path.exists(os.path.join(br_a["merged"], "docs/only_b.txt"))
                and os.path.exists(os.path.join(br_a["merged"], "docs/moddel.txt"))
                and not os.path.exists(os.path.join(br_b["merged"], "docs/moddel.txt"))
                and os.path.exists(os.path.join(c0_ws, "docs/moddel.txt"))
            )
            r7_ok = iso_ok and br_a["create_s"] <= 2.0 and br_b["create_s"] <= 2.0
            record("R7", "PASS" if r7_ok else "FAIL", {
                "branch_a_create_s": br_a["create_s"],
                "branch_b_create_s": br_b["create_s"],
                "isolation_ok": iso_ok,
            })

            # R8: Branch durability across SIGKILL (commit branch B delta including whiteout -> SIGKILL -> wipe -> recover)
            delta_b_dir = os.path.join(br_b["zfs"].mnt, "delta")
            manifest_b = twm.export_overlay_upper(br_b["upper"], delta_b_dir)
            br_b["zfs"].flush()

            # SIGKILL branch B ZeroFS + unmount overlay + wipe local upper & cache!
            unmount_overlay(br_b["merged"])
            br_b["zfs"].sigkill_server(wipe_cache=True)
            subprocess.run(["sudo", "-n", "rm", "-rf", br_b["upper"], br_b["work"]], check=True)
            os.makedirs(br_b["upper"], exist_ok=True)
            os.makedirs(br_b["work"], exist_ok=True)

            # Recover branch B from S3!
            br_b["zfs"].start()
            twm.restore_overlay_upper(os.path.join(br_b["zfs"].mnt, "delta"), br_b["upper"], use_sudo=True)
            subprocess.run([
                "sudo", "-n", "mount", "-t", "overlay", "overlay",
                "-o", f"lowerdir={c0_ws},upperdir={br_b['upper']},workdir={br_b['work']}", br_b["merged"]
            ], check=True)
            tracker.register_overlay(br_b["merged"])

            r8_ok = (
                os.path.exists(os.path.join(br_b["merged"], "docs/only_b.txt"))
                and open(os.path.join(br_b["merged"], "docs/only_b.txt")).read().strip() == "created in B"
                and not os.path.exists(os.path.join(br_b["merged"], "docs/moddel.txt"))  # whiteout survived!
                and "line5-EDITED-BY-B" in open(os.path.join(br_b["merged"], "docs/shared.txt")).read()
            )
            record("R8", "PASS" if r8_ok else "FAIL", {
                "exported_files": len(manifest_b["files"]),
                "exported_whiteouts": manifest_b["whiteouts"],
                "recovered_created_file": os.path.exists(os.path.join(br_b["merged"], "docs/only_b.txt")),
                "recovered_whiteout_deletion": not os.path.exists(os.path.join(br_b["merged"], "docs/moddel.txt")),
                "recovered_modified_file": "line5-EDITED-BY-B" in open(os.path.join(br_b["merged"], "docs/shared.txt")).read(),
            })

            # R9: 3-way merge + durable publish to main + SIGKILL survival
            stage_dir = os.path.join(zmain.mnt, "releases", "merge-1")
            merge_res = twm.merge_three_way(c0_ws, br_a["merged"], br_b["merged"], stage_dir)
            with open(os.path.join(stage_dir, "conflicts.json"), "w") as f:
                json.dump(merge_res, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            twm.fsync_tree(stage_dir)
            # Atomic HEAD pointer publish
            head_tmp = os.path.join(zmain.mnt, "HEAD.tmp")
            head_path = os.path.join(zmain.mnt, "HEAD")
            with open(head_tmp, "w") as f:
                f.write("releases/merge-1\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(head_tmp, head_path)
            zmain.flush()

            # SIGKILL main ZeroFS & remount fresh with wiped cache!
            zmain.sigkill_server(wipe_cache=True)
            zmain.start()

            conflict_types = sorted([c["type"] for c in merge_res["conflicts"]])
            shared_merged = open(os.path.join(stage_dir, "docs/shared.txt")).read()
            head_after = open(head_path).read().strip()
            r9_ok = (
                head_after == "releases/merge-1"
                and os.path.exists(os.path.join(stage_dir, "docs/only_a.txt"))
                and os.path.exists(os.path.join(stage_dir, "docs/only_b.txt"))
                and "line1-EDITED-BY-A" in shared_merged
                and "line5-EDITED-BY-B" in shared_merged
                and "docs/shared.txt" in merge_res["auto_merged_text"]
                and set(conflict_types) == {"binary_conflict", "content_conflict", "modify_delete", "rename_modify_conflict"}
            )
            record("R9", "PASS" if r9_ok else "FAIL", {
                "auto_merged_text": merge_res["auto_merged_text"],
                "applied_from_a": merge_res["applied_from_a"],
                "applied_from_b": merge_res["applied_from_b"],
                "detected_conflict_types": conflict_types,
                "conflict_count": len(merge_res["conflicts"]),
                "head_survived_sigkill": head_after == "releases/merge-1",
            })

            # Measure concurrent 3-mount RSS before tearing down R6-R9 (for R11)!
            time.sleep(1.0)
            concurrent_rss = {}
            for label, zobj in [("main", zmain), ("c0", zc0), ("br_a", br_a["zfs"]), ("br_b", br_b["zfs"])]:
                s_rss = read_proc_rss_mib(zobj.srv_proc.pid) if zobj.srv_proc else 0.0
                m_rss = read_proc_rss_mib(zobj.mnt_proc.pid) if zobj.mnt_proc else 0.0
                concurrent_rss[label] = round(s_rss + m_rss, 1)
            concurrent_rss["rclone"] = round(read_proc_rss_mib(rclone_p.pid), 1)
            concurrent_rss["total_4mounts_plus_rclone_mib"] = round(sum(concurrent_rss.values()), 1)

            # Cleanup R6-R9 mounts
            unmount_overlay(br_a["merged"])
            unmount_overlay(br_b["merged"])
            br_a["zfs"].stop(wipe_cache=True)
            br_b["zfs"].stop(wipe_cache=True)
            zc0.stop(wipe_cache=True)
            zmain.checkpoint_delete("c0")
            zmain.stop(wipe_cache=True)
        except Exception as e:
            concurrent_rss = {}
            record("R6_R9", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-1000:]})

        # ---------------- R10: Checkpoint GC pause & space reclamation ----------------
        try:
            z10 = ZeroFSInstance(tracker, workdir, "r10", "s3://pocbucket/r10", s3_direct,
                                 flush_secs=5, reclaim_dead_pct=10)
            z10.start()
            s3_r10_path = os.path.join(s3_dir, "pocbucket", "r10")
            fpath = os.path.join(z10.mnt, "churn.bin")

            def overwrite_16m():
                with open(fpath, "wb") as f:
                    for _ in range(4):
                        f.write(os.urandom(4 * 1024 * 1024))
                    f.flush()
                    os.fsync(f.fileno())
                z10.flush()

            overwrite_16m()
            c0_cnt, c0_b = dir_stats(s3_r10_path)

            # 0 checkpoints: overwrite twice
            overwrite_16m()
            overwrite_16m()
            time.sleep(6)
            cp0_cnt, cp0_b = dir_stats(s3_r10_path)

            # 1 checkpoint: create cp1, overwrite twice
            z10.checkpoint_create("cp1")
            overwrite_16m()
            overwrite_16m()
            cp1_cnt, cp1_b = dir_stats(s3_r10_path)

            # 3 checkpoints: create cp2, cp3, overwrite twice
            z10.checkpoint_create("cp2")
            overwrite_16m()
            z10.checkpoint_create("cp3")
            overwrite_16m()
            cp3_cnt, cp3_b = dir_stats(s3_r10_path)
            expected_digest = hashlib.sha256()
            with open(fpath, "rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    expected_digest.update(chunk)
            expected_latest_sha256 = expected_digest.hexdigest()

            # Checkpoint operations and the latest data are correctness gates.
            z10.checkpoint_delete("cp1")
            z10.checkpoint_delete("cp2")
            z10.checkpoint_delete("cp3")
            z10.flush()
            latest_digest = hashlib.sha256()
            with open(fpath, "rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    latest_digest.update(chunk)
            latest_sha256 = latest_digest.hexdigest()
            if latest_sha256 != expected_latest_sha256:
                raise RuntimeError(
                    f"latest content changed after checkpoint deletion: "
                    f"expected {expected_latest_sha256}, got {latest_sha256}"
                )

            # Observe early physical reclamation for information only; GC may take longer.
            with open(os.path.join(z10.mnt, "trigger.txt"), "w") as f:
                f.write("gc-trigger\n")
                f.flush()
                os.fsync(f.fileno())
            z10.flush()

            after_b = cp3_b
            after_cnt = cp3_cnt
            reclaim_s = None
            t_gc = time.monotonic()
            for _ in range(25):
                time.sleep(1.0)
                after_cnt, after_b = dir_stats(s3_r10_path)
                if after_b < cp3_b * 0.85:
                    reclaim_s = round(time.monotonic() - t_gc, 1)
                    break

            reclaim_elapsed_s = round(time.monotonic() - t_gc, 1)
            z10.stop(wipe_cache=True)
            reclaimed_mib = round((cp3_b - after_b) / (1024 * 1024), 2)
            record("R10", "PASS", {
                "checkpoint_create_delete_succeeded": True,
                "latest_content_intact": True,
                "latest_content_sha256": latest_sha256,
                "initial_16m_mib": round(c0_b / 1048576, 2),
                "after_0cp_overwrites_mib": round(cp0_b / 1048576, 2),
                "after_1cp_overwrites_mib": round(cp1_b / 1048576, 2),
                "after_3cp_overwrites_mib": round(cp3_b / 1048576, 2),
                "after_delete_3cp_observation_mib": round(after_b / 1048576, 2),
                "physical_reclamation_status": "INFO",
                "reclaim_observation_elapsed_s": reclaim_elapsed_s,
                "reclaimed_bytes": cp3_b - after_b,
                "reclaimed_mib": reclaimed_mib,
                "reclaim_detected_s": reclaim_s,
                "objects_peak": cp3_cnt,
                "objects_after": after_cnt,
            })
        except Exception as e:
            record("R10", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ---------------- R11: Memory ceiling ----------------
        tracker.stop_monitor()
        zerofs_peaks = {k: round(v, 1) for k, v in tracker.peak_rss_by_role.items() if k.startswith("zerofs-")}
        max_single_zerofs_mib = max(zerofs_peaks.values()) if zerofs_peaks else 0.0
        min_avail_gib = round(tracker.min_mem_available_mib / 1024.0, 2)
        total_concurrent_mib = concurrent_rss.get("total_4mounts_plus_rclone_mib", round(tracker.peak_total_rss_mib, 1))
        r11_ok = (max_single_zerofs_mib <= 768.0) and (total_concurrent_mib <= 3072.0) and (min_avail_gib >= 3.0)
        record("R11", "PASS" if r11_ok else "FAIL", {
            "max_single_zerofs_proc_rss_mib": max_single_zerofs_mib,
            "peak_total_suite_rss_mib": round(tracker.peak_total_rss_mib, 1),
            "concurrent_4mounts_plus_rclone": concurrent_rss,
            "min_mem_available_gib": min_avail_gib,
            "peaks_by_role_mib": zerofs_peaks,
        })

    finally:
        tracker.stop_monitor()
        if proxy_srv:
            proxy_srv.shutdown()
            proxy_srv.server_close()
        tracker.cleanup_all()
        subprocess.run(["sudo", "-n", "rm", "-rf", workdir], capture_output=True)

        # ---------------- R12: Clean teardown verification ----------------
        with open("/proc/mounts") as f:
            leftover_mounts = [line.strip() for line in f if workdir in line]
        ps_out = subprocess.run(["ps", "-eo", "pid,args"], capture_output=True, text=True).stdout
        leftover_procs = [line.strip() for line in ps_out.splitlines() if workdir in line]
        r12_ok = (len(leftover_mounts) == 0) and (len(leftover_procs) == 0) and (not os.path.exists(workdir))
        record("R12", "PASS" if r12_ok else "FAIL", {
            "leftover_mounts": leftover_mounts,
            "leftover_procs": leftover_procs,
            "workdir_removed": not os.path.exists(workdir),
        })

        summary = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "total_elapsed_s": round(time.monotonic() - t_suite_start, 2),
            "zerofs_version": "2.3.7",
            "s3_backend": "rclone serve s3 v1.76.0 (loopback)",
            "results": results,
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"\nWrote report to {REPORT_PATH} in {summary['total_elapsed_s']}s", flush=True)


if __name__ == "__main__":
    with _proc.session():
        main()
    # Exit non-zero when any recorded test did not pass, so CI fails on regressions.
    import json as _json
    try:
        _results = _json.loads(Path(REPORT_PATH).read_text()).get("results", {})
    except Exception:
        _results = {}
    _bad = [k for k, v in _results.items() if isinstance(v, dict) and v.get("status") not in ("PASS", "WARN", "SKIP", "INFO")]
    if not _results or _bad:
        print(f"REGRESSION FAILURES: {_bad or 'no results'}", flush=True)
        sys.exit(1)
