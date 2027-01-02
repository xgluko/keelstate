#!/usr/bin/env python3
"""M5 Regression Test Suite: Metering + Confirmed Engine Fail-Closed Fixes (#4, #5, #15, #20, #23, #24)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import http.client, http.server, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
from urllib.parse import urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib as lib, r2_usage, s3_epoch

def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def ctl(args, env, check=False):
    r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    out = json.loads(r.stdout) if r.stdout.strip() else {}
    if check and r.returncode != 0:
        raise RuntimeError(f"{args} rc={r.returncode}: {out} | {r.stderr[:200]}")
    return r.returncode, out

def main():
    wd = _proc.mkdtemp(prefix="grail-m5-reg-")
    s3dir = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    p_rc, p_px = fp(), fp()
    rc_proc = _proc.spawn(["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{p_rc}", "--auth-key", "ak123456,sk123456"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", p_rc), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)

    # Fault injection knobs for proxy
    fault = {"fail_owner_get_after_put": False, "owner_put_seen": False, "post_put_gets": 0, "fail_all_puts": False, "spoof_412_after_put": False}
    lock = threading.Lock()

    class FaultProxy(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            clen = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(clen) if clen > 0 else b""
            u = urlsplit(self.path)
            is_owner = u.path.endswith("/owner.json")
            with lock:
                if is_owner and self.command == "PUT":
                    fault["owner_put_seen"] = True
                if is_owner and self.command == "GET" and fault["fail_owner_get_after_put"] and fault["owner_put_seen"]:
                    fault["post_put_gets"] += 1
                    # Cold starts may skip the pre-spawn read. Inject only once this
                    # test's filesystem is actually mounted, independent of read counts.
                    runtime = os.path.join(wd, "run_" + fault.get("tag", "t4"))
                    mounted = [m for m in _proc.mounts() if _proc._within(m["mnt"], runtime)]
                    if mounted:
                        state = lib.read_json_safe(os.path.join(wd, "reg_" + fault.get("tag", "t4"), "workspaces", "ds", "state.json")) or {}
                        fault.setdefault("injected", []).append(state)
                        self.close_connection = True
                        self.send_response(500); self.send_header("Content-Length", "6"); self.send_header("Connection", "close"); self.end_headers(); self.wfile.write(b"err500"); return
                if fault["fail_all_puts"] and self.command in ("PUT", "POST"):
                    self.close_connection = True; self.send_response(503); self.send_header("Content-Length", "6"); self.send_header("Connection", "close"); self.end_headers(); self.wfile.write(b"err503"); return
                spoof_412 = fault["spoof_412_after_put"] and is_owner and self.command == "PUT"
                if spoof_412:
                    fault["spoof_412_after_put"] = False
            conn = http.client.HTTPConnection("127.0.0.1", p_rc, timeout=30)
            hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive")}
            conn.request(self.command, self.path, body=body, headers=hdrs)
            resp = conn.getresponse(); data = resp.read(); conn.close()
            if spoof_412 and resp.status in (200, 201):
                self.send_response(412); self.send_header("Content-Length", "0"); self.end_headers(); return
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"): self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD": self.wfile.write(data)
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", p_px), FaultProxy)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    def make_env(tag):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": f"h_{tag}", "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg_{tag}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{tag}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{tag}"),
            "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{p_px}", "GRAIL_R2_BUCKET": "bkt",
            "GRAIL_R2_REGION": "us-east-1", "GRAIL_R2_PREFIX": f"grail/{tag}",
            "GRAIL_ALLOW_HTTP": "true", "AWS_ACCESS_KEY_ID": "ak123456", "AWS_SECRET_ACCESS_KEY": "sk123456",
            "ZEROFS_PASSWORD": "good-password-12345",
        })
        return e

    results = {}
    try:
        # M5-01: mpart classification & conservative weight
        assert r2_usage.classify_otrace_op("mpart  | 1234 B | 45ms | segments/00/abc") == ("class_a", "multipart")
        assert r2_usage.otrace_op_weight("multipart") == 3
        assert r2_usage.otrace_op_weight("put") == 1
        results["M5-01_mpart_otrace"] = "PASS"

        # M5-03 (#4): Post-start owner check fails closed on S3 error
        # A delayed promoter additionally performs the pre-spawn ownership check.
        for tag, delay in (("t4", None), ("t4slow", "0.2")):
            env4 = make_env(tag)
            if delay is not None:
                env4["GRAIL_TEST_DELAY_BEFORE_SPAWN_SECS"] = delay
            with lock:
                fault["tag"] = tag
                fault["injected"] = []
                fault["owner_put_seen"] = False
                fault["post_put_gets"] = 0
                fault["fail_owner_get_after_put"] = True
            try:
                rc4, out4 = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env4)
            finally:
                with lock: fault["fail_owner_get_after_put"] = False
            assert rc4 != 0 and out4.get("reason") == "owner_check_failed", f"Expected fail-closed owner_check_failed, got rc={rc4} out={out4}"
            injected = fault["injected"]
            assert injected and injected[0].get("srv_pid"), "Post-start fault was not injected while ZeroFS was mounted"
            # Cleanup clears local state, so also check the identities recorded at injection.
            st4 = lib.read_json_safe(os.path.join(env4["GRAIL_REGISTRY_DIR"], "workspaces", "ds", "state.json")) or {}
            for state in [st4] + injected:
                for role in ("srv", "mnt"):
                    assert not lib.pid_matches(state.get(role + "_pid"), state.get(role + "_starttime")), f"Orphan zerofs {role} still alive!"
            assert not _proc.mounts_under([env4["GRAIL_RUNTIME_DIR"], env4["GRAIL_MOUNT_ROOT"]]), "Mount left behind after failed owner check"
            # Recovery: the same dataset must mount after S3 becomes healthy again.
            ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env4, check=True)
            ctl(["unmount", "--dataset", "ds"], env4, check=True)
        results["M5-03_post_start_fail_closed"] = "PASS"

        # M5-04 (#5): Exact CAS rollback (store.last_replaced_rec preserves latest generation, never stale!)
        s3c = s3_epoch.S3Client(f"http://127.0.0.1:{p_px}", "bkt", "ak123456", "sk123456", region="us-east-1")
        store = s3_epoch.EpochStore(s3c, "grail/t5")
        r1, _ = store.promote_epoch("ds", "hostA")
        stale_rec, _ = store.get_owner("ds")  # gen=1
        assert stale_rec["generation"] == 1
        # Concurrent flush by hostA bumps generation to 2!
        flushed_rec = store.record_flush("ds", "hostA", epoch=1)
        assert flushed_rec["generation"] == 2
        # Now hostB promotes (epoch 2), store.last_replaced_rec MUST be generation 2, NOT stale gen 1!
        r2, etag2 = store.promote_epoch("ds", "hostB")
        assert store.last_replaced_rec is not None and store.last_replaced_rec["generation"] == 2
        # Rollback using exact last_replaced_rec restores generation 2!
        assert store.rollback_epoch("ds", etag2, store.last_replaced_rec) is True
        after_rb, _ = store.get_owner("ds")
        assert after_rb["owner"] == "hostA" and after_rb["epoch"] == 1 and after_rb["generation"] == 2
        results["M5-04_exact_cas_rollback"] = "PASS"

        # M5-05 (#15): Unmount flush failure keeps server alive & returns error; retry preserves data!
        env15 = make_env("t15")
        _, o15 = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env15, check=True)
        mp15 = o15["mount_path"]
        srv_pid15 = int(o15["pid"])
        open(os.path.join(mp15, "precious.txt"), "w").write("DO_NOT_LOSE_ME")
        # Fault S3 PUTs so unmount flush fails!
        with lock: fault["fail_all_puts"] = True
        rc_u_fail, out_u_fail = ctl(["unmount", "--dataset", "ds"], env15)
        with lock: fault["fail_all_puts"] = False
        assert rc_u_fail == 5 and out_u_fail.get("reason") == "unmount_flush_failed", f"got rc={rc_u_fail} out={out_u_fail}"
        # Server MUST still be alive!
        os.kill(srv_pid15, 0)
        # Now retry unmount with S3 healthy -> succeeds & flushes precious.txt!
        rc_u_ok, out_u_ok = ctl(["unmount", "--dataset", "ds"], env15)
        assert rc_u_ok == 0 and out_u_ok.get("flushed") is True, f"retry unmount failed: {rc_u_ok} {out_u_ok}"
        # Verify cache-e* dir cleaned up (#24)!
        rdir15 = os.path.join(env15["GRAIL_RUNTIME_DIR"], "workspaces", "ds")
        leftover_caches = [d for d in os.listdir(rdir15) if d.startswith("cache-e")] if os.path.isdir(rdir15) else []
        assert leftover_caches == [], f"cache-e* leaked: {leftover_caches}"
        # Remount and verify precious.txt was preserved!
        _, o15v = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env15, check=True)
        assert open(os.path.join(o15v["mount_path"], "precious.txt")).read() == "DO_NOT_LOSE_ME"
        ctl(["unmount", "--dataset", "ds"], env15, check=True)
        results["M5-05_unmount_flush_fail_keeps_server"] = "PASS"
        results["M5-08_cache_e_cleanup"] = "PASS"

        # M5-06 (#20): Ambiguous 412 after PUT succeeds (promote_epoch with promote_id=None & record_flush)
        store20 = s3_epoch.EpochStore(s3c, "grail/t20")
        with lock: fault["spoof_412_after_put"] = True
        r20, _ = store20.promote_epoch("ds", "hostA")  # promote_id=None!
        assert r20["owner"] == "hostA" and r20["epoch"] == 1
        with lock: fault["spoof_412_after_put"] = True
        f20 = store20.record_flush("ds", "hostA", epoch=1)
        assert f20["generation"] == 2
        results["M5-06_ambiguous_412_idempotent"] = "PASS"

        # M5-07 (#23): Corrupt r2_usage.json fails closed without destroying file!
        env23 = make_env("t23")
        os.makedirs(env23["GRAIL_REGISTRY_DIR"], exist_ok=True)
        upath = os.path.join(env23["GRAIL_REGISTRY_DIR"], "r2_usage.json")
        corrupt_bytes = "{corrupt-ledger-do-not-destroy"
        open(upath, "w").write(corrupt_bytes)
        rc_u23, out_u23 = ctl(["usage"], env23)
        assert rc_u23 == 5 and out_u23.get("reason") == "corrupt_usage_ledger", f"usage got {rc_u23} {out_u23}"
        rc_p23, out_p23 = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless"], env23)
        assert rc_p23 == 5 and out_p23.get("reason") == "corrupt_usage_ledger", f"promote got {rc_p23} {out_p23}"
        assert open(upath).read() == corrupt_bytes, "Corrupt ledger file was modified/destroyed!"
        results["M5-07_corrupt_ledger_fail_closed"] = "PASS"

        print(json.dumps({"ok": True, "results": results}, indent=2))
    finally:
        srv.shutdown(); rc_proc.kill(); rc_proc.wait(timeout=5); shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()
