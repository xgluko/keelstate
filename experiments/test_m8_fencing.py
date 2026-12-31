#!/usr/bin/env python3
"""M8 Fencing, Stale-Read Window, Lease Expiry, Reverse-Fencing RC, and Takeover Hook Suite."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import http.client
import http.server
import json
import os
import shutil
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
STOCK_ZEROFS = "./bin/zerofs"
PATCHED_ZEROFS = "./bin/zerofs-patched"


def pid_alive_local(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class FaultableS3Proxy:
    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.port = free_port()
        self.lock = threading.Lock()
        self.fail_owner_gets = False
        self.fail_owner_puts_412 = False
        self.owner_get_count = 0
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _fwd(self):
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                m = self.command.upper()
                u = urllib.parse.urlsplit(self.path)
                is_owner_get = (m == "GET" and u.path.endswith("/owner.json"))
                is_owner_put = (m == "PUT" and u.path.endswith("/owner.json"))
                with parent.lock:
                    if is_owner_get:
                        parent.owner_get_count += 1
                    should_fail = parent.fail_owner_gets and is_owner_get
                    should_412 = parent.fail_owner_puts_412 and is_owner_put
                if should_fail:
                    msg = b"Service Unavailable (partition test)"
                    self.send_response(503, "Service Unavailable")
                    self.send_header("Content-Length", str(len(msg)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(msg)
                    return
                if should_412:
                    msg = b"Precondition Failed (CAS test)"
                    self.send_response(412, "Precondition Failed")
                    self.send_header("Content-Length", str(len(msg)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(msg)
                    return

                conn = http.client.HTTPConnection("127.0.0.1", parent.upstream_port, timeout=30)
                hdrs = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("connection", "keep-alive", "proxy-connection", "transfer-encoding", "accept-encoding")
                }
                hdrs["Connection"] = "close"
                conn.request(m, self.path, body=body if body else None, headers=hdrs)
                resp = conn.getresponse()
                rbody = b"" if m == "HEAD" else resp.read()
                self.send_response(resp.status, resp.reason)
                clen = None
                for k, v in resp.getheaders():
                    if k.lower() == "content-length":
                        clen = v
                        continue
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", clen if (m == "HEAD" and clen is not None) else str(len(rbody)))
                self.send_header("Connection", "close")
                self.end_headers()
                if m != "HEAD" and rbody:
                    self.wfile.write(rbody)
                conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _fwd

            def log_message(self, *a):
                pass

        class TSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = TSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def make_env(wd: str, tag: str, zbin: str, proxy_port: int, prefix: str = "grail/f8") -> dict:
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": f"h-{tag}",
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{tag}"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{tag}"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{tag}"),
        "GRAIL_ZEROFS_BIN": zbin,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": "bkt",
        "GRAIL_R2_REGION": "us-east-1",
        "GRAIL_R2_PREFIX": prefix,
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "ak123456",
        "AWS_SECRET_ACCESS_KEY": "sk123456",
        "ZEROFS_PASSWORD": "f8-test-password-12345",
    })
    return e


def run_ctl(args: list, env: dict):
    r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw_stdout": r.stdout}
    return r.returncode, out, r.stderr


def wait_read_fail(path: str, t0: float, timeout: float = 15.0):
    last_ok = None
    first_fail = None
    err_str = None
    while time.monotonic() - t0 < timeout:
        dt = round(time.monotonic() - t0, 3)
        try:
            with open(path, "r") as f:
                _ = f.read()
            last_ok = dt
        except OSError as exc:
            first_fail = dt
            err_str = str(exc)
            break
        time.sleep(0.1)
    return last_ok, first_fail, err_str


def main() -> int:
    wd = _proc.mkdtemp(prefix="grail-m8-f8-")
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    rc_port = free_port()
    rc_proc = _proc.spawn(
        [shutil.which("rclone") or "rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{rc_port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", rc_port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)

    proxy = FaultableS3Proxy(rc_port)
    report = {"tests": {}}
    try:
        # ------------------------------------------------------------------
        # F8-01: Stale-read window shrinking (epoch-lease poll vs 30s manifest poll)
        # ------------------------------------------------------------------
        ds1 = "ds-f8-stale"
        env_a = make_env(wd, "f1a", PATCHED_ZEROFS, proxy.port)
        env_b = make_env(wd, "f1b", STOCK_ZEROFS, proxy.port)
        rc, oa, ea = run_ctl(["promote", "--dataset", ds1, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--fencing-poll-secs", "1.5"], env_a)
        assert rc == 0, (rc, oa, ea)
        with open(os.path.join(oa["mount_path"], "a.txt"), "w") as f:
            f.write("v1-from-a")
        rc, _, _ = run_ctl(["flush", "--dataset", ds1], env_a)
        assert rc == 0

        t0 = time.monotonic()
        rc, ob, eb = run_ctl(["promote", "--dataset", ds1, "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, (rc, ob, eb)
        last_ok, first_fail, err_str = wait_read_fail(os.path.join(oa["mount_path"], "a.txt"), t0, timeout=10.0)
        assert first_fail is not None and first_fail <= 5.0, f"Expected fast stale-read cutoff <=5s, got first_fail={first_fail}s"

        time.sleep(0.5)
        rc_s, st_a, _ = run_ctl(["status", "--dataset", ds1], env_a)
        assert rc_s == 0
        assert st_a["fenced"] is True and st_a["mount_state"] == "fenced", st_a
        assert st_a.get("fenced_reason") == "epoch_superseded", st_a
        assert st_a.get("takeover_hook_result") is None, "Hook must be off by default"

        run_ctl(["unmount", "--dataset", ds1], env_b)
        run_ctl(["unmount", "--dataset", ds1], env_a)
        report["tests"]["F8-01_stale_read_cutoff"] = {"pass": True, "last_ok_s": last_ok, "first_fail_s": first_fail, "err": err_str}
        print(f"[PASS] F8-01_stale_read_cutoff (first_fail={first_fail}s, reason=epoch_superseded)")

        # ------------------------------------------------------------------
        # F8-02 (F-02): 35s R2 outage -> detach FUSE (stop stale reads), keep ZeroFS alive,
        # do NOT fire takeover_hook, auto-remount & preserve data when R2 recovers!
        # ------------------------------------------------------------------
        ds2 = "ds-f8-lease"
        env_l = make_env(wd, "f2", PATCHED_ZEROFS, proxy.port)
        outage_hook_marker = os.path.join(wd, "outage_hook_must_not_exist.txt")
        rc, ol, el = run_ctl([
            "promote", "--dataset", ds2, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning",
            "--fencing-poll-secs", "1.0", "--lease-ttl-secs", "3.0",
            "--takeover-hook", f"echo fired > {outage_hook_marker}",
        ], env_l)
        assert rc == 0, (rc, ol, el)
        with open(os.path.join(ol["mount_path"], "l.txt"), "w") as f:
            f.write("lease-data-flushed")
        rc, _, _ = run_ctl(["flush", "--dataset", ds2], env_l)
        assert rc == 0

        # Brief 1.2s blip should NOT detach
        proxy.fail_owner_gets = True
        time.sleep(1.2)
        proxy.fail_owner_gets = False
        time.sleep(1.3)
        assert open(os.path.join(ol["mount_path"], "l.txt")).read() == "lease-data-flushed", "Transient blip must not detach!"

        # Simulate a 35s R2 outage (>3s TTL): FUSE MUST detach (reads fail), ZeroFS MUST stay alive, hook MUST NOT fire!
        t_part = time.monotonic()
        proxy.fail_owner_gets = True
        last_ok2, first_fail2, err2 = wait_read_fail(os.path.join(ol["mount_path"], "l.txt"), t_part, timeout=10.0)
        assert first_fail2 is not None and first_fail2 <= 7.0, f"Lease did not detach FUSE on outage: first_fail2={first_fail2}"

        # Hold outage to 35s total while checking ZeroFS stays alive & hook does not run
        time.sleep(max(0.0, 35.0 - (time.monotonic() - t_part)))
        rc_s2, st_l, _ = run_ctl(["status", "--dataset", ds2], env_l)
        assert st_l["srv_alive"] is True, f"ZeroFS must NOT be killed on lease_expired outage! {st_l}"
        assert st_l["mount_state"] == "lease_expired", f"Expected mount_state=lease_expired, got {st_l}"
        assert not os.path.exists(outage_hook_marker), "Takeover hook MUST NOT fire on lease_expired!"

        # Restore R2 after 35s outage -> watchdog confirms ownership and auto-remounts FUSE!
        proxy.fail_owner_gets = False
        t_rec = time.monotonic()
        recovered = False
        while time.monotonic() - t_rec < 12.0:
            _, st_rec, _ = run_ctl(["status", "--dataset", ds2], env_l)
            if st_rec.get("mount_state") == "mounted" and st_rec.get("mounted") is True:
                recovered = True
                break
            time.sleep(0.3)
        assert recovered, f"Watchdog failed to recover mount after 35s R2 outage: {st_rec}"
        assert open(os.path.join(ol["mount_path"], "l.txt")).read() == "lease-data-flushed", "Flushed data lost after outage recovery!"
        assert not os.path.exists(outage_hook_marker), "Takeover hook fired during outage recovery!"
        run_ctl(["unmount", "--dataset", ds2], env_l)
        report["tests"]["F8-02_35s_outage_no_kill_and_recover"] = {
            "pass": True,
            "first_fail_s": first_fail2,
            "outage_secs": 35,
            "srv_alive_during_outage": True,
            "recovered_remount": True,
        }
        print(f"[PASS] F8-02_35s_outage_no_kill_and_recover (detach={first_fail2}s, 35s outage, srv_alive=True, hook=not_fired, remount=OK)")

        # ------------------------------------------------------------------
        # F8-03: Reverse fencing flush rc=4 (both patched->stock and stock->patched) + clean unmount rc=6
        # ------------------------------------------------------------------
        for tag_dir, bin_a, args_a, bin_b, args_b in [
            ("p2s", PATCHED_ZEROFS, ["--cost-tuning", "--fencing-poll-secs", "1.0"], STOCK_ZEROFS, []),
            ("s2p", STOCK_ZEROFS, ["--fencing-poll-secs", "1.0"], PATCHED_ZEROFS, ["--cost-tuning"]),
        ]:
            ds3 = f"ds-f8-{tag_dir}"
            ea3 = make_env(wd, f"3a-{tag_dir}", bin_a, proxy.port)
            eb3 = make_env(wd, f"3b-{tag_dir}", bin_b, proxy.port)
            rc, oa3, _ = run_ctl(["promote", "--dataset", ds3, "--guard-mode", "rootless", "--profile", "mirror"] + args_a, ea3)
            assert rc == 0
            with open(os.path.join(oa3["mount_path"], "x.txt"), "w") as f:
                f.write("from-a")
            rc, _, _ = run_ctl(["flush", "--dataset", ds3], ea3)
            assert rc == 0

            rc, ob3, _ = run_ctl(["promote", "--dataset", ds3, "--guard-mode", "rootless", "--profile", "mirror"] + args_b, eb3)
            assert rc == 0
            # Wait for watchdog on A to ALREADY kill srv_pid and mark status="fenced"
            t_w = time.monotonic()
            while time.monotonic() - t_w < 8.0:
                _, st_check, _ = run_ctl(["status", "--dataset", ds3], ea3)
                if st_check.get("fenced") and not st_check.get("srv_alive"):
                    break
                time.sleep(0.2)
            assert st_check.get("fenced") and not st_check.get("srv_alive"), f"{tag_dir}: expected dead fenced server: {st_check}"

            # Now call flush on already-stopped fenced writer -> MUST return rc=4 (NOT rc=6!)
            rc_fl, ofl, _ = run_ctl(["flush", "--dataset", ds3], ea3)
            assert rc_fl == 4 and ofl.get("reason") == "fenced", f"{tag_dir}: expected rc=4 fenced, got rc={rc_fl} out={ofl}"
            run_ctl(["unmount", "--dataset", ds3], eb3)
            run_ctl(["unmount", "--dataset", ds3], ea3)

            # After explicit unmount, flush MUST return rc=6 not_mounted
            rc_un, oun, _ = run_ctl(["flush", "--dataset", ds3], eb3)
            assert rc_un == 6 and oun.get("reason") == "not_mounted", f"{tag_dir}: expected rc=6 not_mounted, got rc={rc_un} out={oun}"

        report["tests"]["F8-03_bidirectional_flush_rc4"] = {"pass": True}
        print("[PASS] F8-03_bidirectional_flush_rc4 (patched->stock rc=4, stock->patched rc=4, unmounted rc=6)")

        # ------------------------------------------------------------------
        # F8-04: Optional takeover hook (normal execution + env hygiene + timeout/no-hang + no fire on unmount)
        # ------------------------------------------------------------------
        ds4 = "ds-f8-hook"
        marker = os.path.join(wd, "hook_ran.json")
        hook_script = os.path.join(wd, "on_takeover.py")
        with open(hook_script, "w") as f:
            f.write(
                "import json, os, sys\n"
                f"out = {marker!r}\n"
                "data = {k: os.environ.get(k) for k in ("
                "'GRAIL_DATASET','GRAIL_HOST_ID','GRAIL_MOUNT_PATH','GRAIL_LOCAL_EPOCH','GRAIL_NEW_EPOCH','GRAIL_NEW_OWNER','GRAIL_FENCE_REASON'"
                ")}\n"
                "data['has_secret'] = any(k in os.environ for k in ('AWS_SECRET_ACCESS_KEY','ZEROFS_PASSWORD','AWS_ACCESS_KEY_ID'))\n"
                "with open(out, 'w') as fp: json.dump(data, fp)\n"
                "print('hook-ok-stopped-agent')\n"
            )
        os.chmod(hook_script, 0o755)
        cfg4 = os.path.join(wd, "cfg4.json")
        with open(cfg4, "w") as f:
            json.dump({
                "fencing_poll_secs": 1.0,
                "takeover_hook": [sys.executable, hook_script],
                "takeover_hook_timeout_secs": 10.0,
            }, f)

        e4a = make_env(wd, "4a", PATCHED_ZEROFS, proxy.port)
        e4b = make_env(wd, "4b", STOCK_ZEROFS, proxy.port)
        # First verify clean unmount does NOT run the hook
        rc, _, _ = run_ctl(["promote", "--config", cfg4, "--dataset", ds4, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], e4a)
        assert rc == 0
        rc, _, _ = run_ctl(["unmount", "--config", cfg4, "--dataset", ds4], e4a)
        assert rc == 0
        time.sleep(0.5)
        assert not os.path.exists(marker), "Takeover hook MUST NOT run on clean unmount!"

        # Now remount and trigger real takeover
        rc, _, _ = run_ctl(["promote", "--config", cfg4, "--dataset", ds4, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], e4a)
        assert rc == 0
        rc, _, _ = run_ctl(["promote", "--dataset", ds4, "--guard-mode", "rootless", "--profile", "default"], e4b)
        assert rc == 0

        t_h = time.monotonic()
        while time.monotonic() - t_h < 8.0 and not os.path.exists(marker):
            time.sleep(0.2)
        assert os.path.exists(marker), "Takeover hook did not run on fencing!"
        hdata = json.loads(open(marker).read())
        assert hdata["GRAIL_DATASET"] == ds4, hdata
        assert hdata["GRAIL_HOST_ID"] == "h-4a", hdata
        assert hdata["GRAIL_NEW_OWNER"] == "h-4b", hdata
        assert hdata["GRAIL_FENCE_REASON"] == "epoch_superseded", hdata
        assert hdata["has_secret"] is False, f"Secrets leaked to takeover hook: {hdata}"

        time.sleep(0.5)
        _, st4, _ = run_ctl(["status", "--config", cfg4, "--dataset", ds4], e4a)
        hres = st4.get("takeover_hook_result") or {}
        assert hres.get("ran") is True and hres.get("rc") == 0 and hres.get("timed_out") is False, hres
        run_ctl(["unmount", "--dataset", ds4], e4b)
        run_ctl(["unmount", "--config", cfg4, "--dataset", ds4], e4a)

        # Case C: Hanging hook with child process -> timeout kills process group, no hang!
        ds4t = "ds-f8-hook-to"
        pid_file = os.path.join(wd, "child_sleep.pid")
        hang_cmd = f"sleep 60 & echo $! > {pid_file}; wait"
        e4ta = make_env(wd, "4ta", PATCHED_ZEROFS, proxy.port)
        e4tb = make_env(wd, "4tb", STOCK_ZEROFS, proxy.port)
        rc, _, _ = run_ctl([
            "promote", "--dataset", ds4t, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning",
            "--fencing-poll-secs", "1.0", "--takeover-hook", hang_cmd, "--takeover-hook-timeout-secs", "2.0",
        ], e4ta)
        assert rc == 0
        rc, _, _ = run_ctl(["promote", "--dataset", ds4t, "--guard-mode", "rootless", "--profile", "default"], e4tb)
        assert rc == 0

        t_to = time.monotonic()
        hres_to = None
        while time.monotonic() - t_to < 10.0:
            _, st4t, _ = run_ctl(["status", "--dataset", ds4t], e4ta)
            if st4t.get("takeover_hook_result"):
                hres_to = st4t["takeover_hook_result"]
                break
            time.sleep(0.25)
        assert hres_to is not None and hres_to.get("timed_out") is True, f"Expected hook timeout, got {hres_to}"
        assert hres_to.get("duration_ms", 99999) < 6000, f"Hook hung too long: {hres_to}"
        # Verify background child sleep was killed with the process group!
        if os.path.exists(pid_file):
            cpid = int(open(pid_file).read().strip())
            time.sleep(0.3)
            child_alive = True
            try:
                os.kill(cpid, 0)
            except ProcessLookupError:
                child_alive = False
            assert not child_alive, f"Hanging hook child pid {cpid} survived killpg!"

        run_ctl(["unmount", "--dataset", ds4t], e4tb)
        run_ctl(["unmount", "--dataset", ds4t], e4ta)
        report["tests"]["F8-04_takeover_hook"] = {"pass": True, "normal_hook": hres, "timeout_hook": hres_to}
        print(f"[PASS] F8-04_takeover_hook (no-fire-on-unmount, env-hygiene, timeout killpg in {hres_to['duration_ms']}ms)")

        # ------------------------------------------------------------------
        # F8-05 (F-03): cmd_unmount killing a still-alive fenced server (import signal)
        # ------------------------------------------------------------------
        ds5 = "ds-f8-sigkill-unm"
        e5 = make_env(wd, "5a", STOCK_ZEROFS, proxy.port)
        rc, o5, _ = run_ctl(["promote", "--dataset", ds5, "--guard-mode", "rootless", "--profile", "mirror", "--fencing-poll-secs", "0"], e5)
        assert rc == 0
        # Stop watchdog so srv_pid stays alive, then mark srv.log fenced and call unmount -> must SIGKILL without NameError!
        st5_path = os.path.join(e5["GRAIL_REGISTRY_DIR"], "workspaces", ds5, "state.json")
        st5_j = json.loads(open(st5_path).read())
        os.kill(st5_j["watchdog_pid"], 15)
        time.sleep(0.3)
        with open(st5_j["srv_log"], "a") as lf:
            lf.write("\nERROR fenced: detected newer writer\n")
        rc_u5, ou5, eu5 = run_ctl(["unmount", "--dataset", ds5], e5)
        assert rc_u5 == 0, f"F-03 unmount on live fenced server failed: rc={rc_u5} out={ou5} err={eu5}"
        report["tests"]["F8-05_unmount_live_fenced_sigkill"] = {"pass": True}
        print("[PASS] F8-05_unmount_live_fenced_sigkill (no NameError, rc=0)")

        # ------------------------------------------------------------------
        # F8-06 (F-04): promote_epoch CAS failure restarts local watchdog
        # ------------------------------------------------------------------
        ds6 = "ds-f8-cas-wd"
        e6 = make_env(wd, "6a", PATCHED_ZEROFS, proxy.port)
        rc, o6, _ = run_ctl(["promote", "--dataset", ds6, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--fencing-poll-secs", "5.0"], e6)
        assert rc == 0
        # Trigger real HTTP 412 CAS failure inside store.promote_epoch AFTER watchdog was stopped!
        st6_path = os.path.join(e6["GRAIL_REGISTRY_DIR"], "workspaces", ds6, "state.json")
        old_wd_pid = json.loads(open(st6_path).read())["watchdog_pid"]
        proxy.fail_owner_puts_412 = True
        try:
            rc_fail, ofail, _ = run_ctl(["promote", "--dataset", ds6, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], e6)
        finally:
            proxy.fail_owner_puts_412 = False
        assert rc_fail == 4, f"Expected rc=4 on CAS 412, got {rc_fail} {ofail}"
        time.sleep(0.4)
        new_wd_pid = json.loads(open(st6_path).read())["watchdog_pid"]
        _, st6, _ = run_ctl(["status", "--dataset", ds6], e6)
        # Watchdog is now kept alive across the CAS (so a stalled CAS stays supervised), so the
        # same watchdog pid is acceptable; what matters is that a live watchdog supervises the server.
        assert st6["srv_alive"] is True and st6["watchdog_alive"] is True, (
            f"F-04 watchdog not supervising after CAS 412: old={old_wd_pid} new={new_wd_pid} st={st6}"
        )
        _ho = os.path.join(os.path.dirname(st6_path), "promote_handover.json")
        if os.path.exists(_ho):
            _hoj = json.loads(open(_ho).read())
            assert not pid_alive_local(_hoj.get("pid")), f"promote_handover marker left by live pid: {_hoj}"
        run_ctl(["unmount", "--dataset", ds6], e6)
        report["tests"]["F8-06_promote_cas_fail_restarts_watchdog"] = {"pass": True}
        print("[PASS] F8-06_promote_cas_fail_restarts_watchdog (watchdog_alive=True after rc=4)")

        # ------------------------------------------------------------------
        # F8-07 (F-05): unmount on failed flush (dead server, NOT fenced) must return rc=5, NOT rc=0
        # ------------------------------------------------------------------
        ds7 = "ds-f8-unm-flush-fail"
        e7 = make_env(wd, "7a", STOCK_ZEROFS, proxy.port)
        rc, o7, _ = run_ctl(["promote", "--dataset", ds7, "--guard-mode", "rootless", "--profile", "default", "--fencing-poll-secs", "0"], e7)
        assert rc == 0
        st7_path = os.path.join(e7["GRAIL_REGISTRY_DIR"], "workspaces", ds7, "state.json")
        st7_j = json.loads(open(st7_path).read())
        # Stop watchdog and break rpc.sock (replace with non-socket) while keeping srv_pid alive -> flush fails, rc=5!
        os.kill(st7_j["watchdog_pid"], 15)
        time.sleep(0.3)
        os.unlink(st7_j["sock_rpc"])
        rc_u7, ou7, _ = run_ctl(["unmount", "--dataset", ds7], e7)
        assert rc_u7 == 5 and ou7.get("reason") == "unmount_flush_failed", f"F-05 expected rc=5 unmount_flush_failed, got rc={rc_u7} {ou7}"
        # Clean up dead test server
        os.kill(st7_j["srv_pid"], 9)
        time.sleep(0.2)
        run_ctl(["unmount", "--dataset", ds7], e7)
        report["tests"]["F8-07_unmount_flush_fail_rc5"] = {"pass": True}
        print("[PASS] F8-07_unmount_flush_fail_rc5 (rc=5 unmount_flush_failed, not rc=0)")

        out_p = os.path.join(WT, "experiments", "m8-fencing-local-report.json")
        with open(out_p, "w") as f:
            json.dump(report, f, indent=2)
        print(f"[ALL PASS] M8 Fencing local suite -> {out_p}")
        return 0
    finally:
        proxy.stop()
        rc_proc.terminate()
        try:
            rc_proc.wait(timeout=5)
        except Exception:
            rc_proc.kill()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
