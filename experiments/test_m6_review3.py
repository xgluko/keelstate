#!/usr/bin/env python3
"""M6 Round-3 Review Regression Suite: verifies all 7 confirmed engine findings."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import http.client, http.server, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
from urllib.parse import urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib as lib, s3_epoch

RIGHT_PW = "right-password-123456"
WRONG_PW = "wrong-password-999999"

def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def ctl(args, env, check=False):
    r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    out = json.loads(r.stdout) if r.stdout.strip() else {}
    if check and r.returncode != 0:
        raise RuntimeError(f"{args} rc={r.returncode}: {out} | {r.stderr[:200]}")
    return r.returncode, out

def main():
    wd = _proc.mkdtemp(prefix="grail-m6-r3-")
    s3dir = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    p_rc, p_px = fp(), fp()
    rc_proc = _proc.spawn(["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{p_rc}", "--auth-key", "ak123456,sk123456"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", p_rc), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)

    fault = {"fail_non_owner_gets": False, "hijack_on_next_owner_get": None}
    lock = threading.Lock()
    s3c = s3_epoch.S3Client(f"http://127.0.0.1:{p_px}", "bkt", "ak123456", "sk123456", region="us-east-1")

    class Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            clen = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(clen) if clen > 0 else b""
            u = urlsplit(self.path)
            is_owner = u.path.endswith("/owner.json")
            hijack_cfg = None
            with lock:
                if fault["fail_non_owner_gets"] and not is_owner:
                    self.close_connection = True; self.send_response(503); self.send_header("Content-Length", "6"); self.send_header("Connection", "close"); self.end_headers(); self.wfile.write(b"err503"); return
                if is_owner and self.command == "GET" and fault["hijack_on_next_owner_get"]:
                    hijack_cfg = fault["hijack_on_next_owner_get"]
                    fault["hijack_on_next_owner_get"] = None
            conn = http.client.HTTPConnection("127.0.0.1", p_rc, timeout=30)
            hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive")}
            conn.request(self.command, self.path, body=body, headers=hdrs)
            resp = conn.getresponse(); data = resp.read(); conn.close()
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"): self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                try: self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError): pass
            if hijack_cfg:
                # Immediately promote a rival host right after pre-flush GET owner.json returns!
                h_store = s3_epoch.EpochStore(s3_epoch.S3Client(f"http://127.0.0.1:{p_rc}", "bkt", "ak123456", "sk123456", region="us-east-1"), hijack_cfg["prefix"])
                h_store.promote_epoch(hijack_cfg["dataset"], "rival_host")
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", p_px), Proxy)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    def make_env(tag, pw=RIGHT_PW, prefix=None, host_id=None, reg_dir=None):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host_id or f"h_{tag}", "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": reg_dir or os.path.join(wd, f"reg_{tag}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{tag}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{tag}"),
            "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{p_px}", "GRAIL_R2_BUCKET": "bkt",
            "GRAIL_R2_REGION": "us-east-1", "GRAIL_R2_PREFIX": prefix or f"grail/{tag}",
            "GRAIL_ALLOW_HTTP": "true", "AWS_ACCESS_KEY_ID": "ak123456", "AWS_SECRET_ACCESS_KEY": "sk123456",
            "ZEROFS_PASSWORD": pw,
        })
        return e

    results = {}
    def run_case(name, fn):
        try:
            fn()
            results[name] = "PASS"
        except Exception as e:
            results[name] = f"FAIL: {e}"

    try:
        # R3-01: Wrong password must NOT write its pw_verifier and lock out the right password
        def t_r3_01():
            env = make_env("r301", pw=RIGHT_PW)
            ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env, check=True)
            ctl(["flush", "--dataset", "ds"], env, check=True)
            ctl(["unmount", "--dataset", "ds"], env, check=True)
            # Delete owner.json (missing owner.json on existing volume)
            s3c.request("DELETE", "grail/r301/_grail_meta/ds/owner.json")
            # Attempt promote with WRONG_PW
            rc_w, out_w = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], make_env("r301", pw=WRONG_PW))
            assert rc_w == 3 and out_w.get("reason") == "invalid_password", f"wrong pw got rc={rc_w} out={out_w}"
            # Now RIGHT_PW MUST succeed (not locked out by poisoned verifier!)
            rc_r, out_r = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env)
            assert rc_r == 0, f"right pw locked out! rc={rc_r} out={out_r}"
            # Verify owner.json now has verifier matching RIGHT_PW
            st_ep = s3_epoch.EpochStore(s3c, "grail/r301")
            rec, _ = st_ep.get_owner("ds")
            assert rec and rec.get("pw_salt") and rec.get("pw_verifier"), f"missing verifier after open: {rec}"
            assert lib.verify_password_verifier("ds", RIGHT_PW, rec["pw_salt"], rec["pw_verifier"])
            ctl(["unmount", "--dataset", "ds"], env, check=True)
        run_case("R3-01_wrong_pw_cannot_poison_verifier", t_r3_01)

        # R3-02: Poisoned pw_verifier in owner.json falls back to RO check and heals on RIGHT_PW
        def t_r3_02():
            env = make_env("r302", pw=RIGHT_PW)
            ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env, check=True)
            ctl(["flush", "--dataset", "ds"], env, check=True)
            ctl(["unmount", "--dataset", "ds"], env, check=True)
            # Poison owner.json with WRONG_PW's verifier
            st_ep = s3_epoch.EpochStore(s3c, "grail/r302")
            rec, _ = st_ep.get_owner("ds")
            bad_salt, bad_ver = lib.derive_pbkdf2_verifier("ds", WRONG_PW)
            rec["pw_salt"], rec["pw_verifier"] = bad_salt, bad_ver
            s3c.request("PUT", "grail/r302/_grail_meta/ds/owner.json", body=json.dumps(rec).encode())
            # RIGHT_PW must fall back to RO check, succeed, and heal owner.json!
            rc_r, out_r = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env)
            assert rc_r == 0, f"poisoned verifier locked out right pw! rc={rc_r} out={out_r}"
            rec2, _ = st_ep.get_owner("ds")
            assert lib.verify_password_verifier("ds", RIGHT_PW, rec2["pw_salt"], rec2["pw_verifier"]), "verifier was not healed!"
            ctl(["unmount", "--dataset", "ds"], env, check=True)
        run_case("R3-02_poisoned_verifier_fallback_heals", t_r3_02)

        # R3-03 (#18 revisit): RO password check fails closed on S3 error/timeout instead of allowing promote
        def t_r3_03():
            env = make_env("r303", pw=RIGHT_PW)
            ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env, check=True)
            ctl(["flush", "--dataset", "ds"], env, check=True)
            ctl(["unmount", "--dataset", "ds"], env, check=True)
            # Remove pw_verifier (legacy 6e4b2f5 owner.json)
            st_ep = s3_epoch.EpochStore(s3c, "grail/r303")
            rec, _ = st_ep.get_owner("ds")
            rec.pop("pw_salt", None); rec.pop("pw_verifier", None)
            s3c.request("PUT", "grail/r303/_grail_meta/ds/owner.json", body=json.dumps(rec).encode())
            ep_before = rec["epoch"]
            # Fault non-owner S3 GETs so RO check errors out without seeing Invalid password
            with lock: fault["fail_non_owner_gets"] = True
            try:
                rc_f, out_f = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], make_env("r303", pw=WRONG_PW))
            finally:
                with lock: fault["fail_non_owner_gets"] = False
            assert rc_f == 5 and out_f.get("reason") == "ro_password_check_failed", f"RO check did not fail closed! rc={rc_f} out={out_f}"
            rec_after, _ = st_ep.get_owner("ds")
            assert rec_after["epoch"] == ep_before, f"Epoch advanced despite RO check failure! {ep_before} -> {rec_after['epoch']}"
        run_case("R3-03_ro_check_timeout_fails_closed", t_r3_03)

        # R3-04: --reuse-if-owner must check password even when owner.json has no pw_verifier
        def t_r3_04():
            env = make_env("r304", pw=RIGHT_PW)
            ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env, check=True)
            # Strip pw_verifier from owner.json and local state.json (simulating 6e4b2f5 mount)
            st_ep = s3_epoch.EpochStore(s3c, "grail/r304")
            rec, _ = st_ep.get_owner("ds")
            rec.pop("pw_salt", None); rec.pop("pw_verifier", None)
            s3c.request("PUT", "grail/r304/_grail_meta/ds/owner.json", body=json.dumps(rec).encode())
            spath = os.path.join(env["GRAIL_REGISTRY_DIR"], "workspaces", "ds", "state.json")
            lst = lib.read_json_safe(spath); lst.pop("pw_salt", None); lst.pop("pw_verifier", None); lib.write_json_atomic(spath, lst)
            # Call --reuse-if-owner with WRONG_PW -> MUST reject!
            rc_w, out_w = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], make_env("r304", pw=WRONG_PW))
            assert rc_w == 3 and out_w.get("reason") == "invalid_password" and not out_w.get("reused"), f"reuse accepted wrong pw! rc={rc_w} out={out_w}"
            ctl(["unmount", "--dataset", "ds"], env, check=True)
        run_case("R3-04_reuse_if_owner_checks_pw_without_verifier", t_r3_04)

        # R3-05: --reuse-if-owner must compare s3_url and NOT reuse mount from another prefix/bucket
        def t_r3_05():
            reg = os.path.join(wd, "reg_r305_shared")
            env_a = make_env("r305a", pw=RIGHT_PW, prefix="grail/r305_a", host_id="shared_host", reg_dir=reg)
            env_b = make_env("r305b", pw=RIGHT_PW, prefix="grail/r305_b", host_id="shared_host", reg_dir=reg)
            _, oa = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env_a, check=True)
            data_a = os.path.join(oa["mount_path"], "a.txt")
            with open(data_a, "w") as f:
                f.write("prefix-a")
            ctl(["flush", "--dataset", "ds"], env_a, check=True)
            # Seed owner.json on prefix B with SAME host_id and SAME epoch=1!
            st_b = s3_epoch.EpochStore(s3c, "grail/r305_b")
            st_b.promote_epoch("ds", "shared_host")
            st_a = s3_epoch.EpochStore(s3c, "grail/r305_a")
            spath = os.path.join(reg, "workspaces", "ds", "state.json")
            state_before = lib.read_json_safe(spath)
            owner_a, _ = st_a.get_owner("ds")
            owner_b, _ = st_b.get_owner("ds")
            # Changing prefixes must fail closed and preserve the existing mount.
            for extra in (["--reuse-if-owner"], []):
                rc_b, ob = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"] + extra, env_b)
                assert rc_b != 0 and ob.get("reason") == "prefix_changed" and not ob.get("reused"), f"Wrong prefix accepted: rc={rc_b} oa={oa} ob={ob}"
                state_after = lib.read_json_safe(spath)
                for key in ("srv_pid", "srv_starttime", "mnt_pid", "epoch", "s3_prefix"):
                    assert state_after.get(key) == state_before.get(key), (key, state_before, state_after)
                assert lib.pid_matches(state_before["srv_pid"], state_before["srv_starttime"])
                with open(data_a, "r") as f:
                    assert f.read() == "prefix-a"
                assert st_a.get_owner("ds")[0] == owner_a
                assert st_b.get_owner("ds")[0] == owner_b
            # The original prefix is still reusable.
            _, reused = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], env_a, check=True)
            assert reused.get("reused") is True and reused.get("pid") == oa["pid"], reused
            ctl(["unmount", "--dataset", "ds"], env_a, check=True)
            # A separate host can open prefix B without seeing prefix A's data.
            env_b_other = make_env("r305b", pw=RIGHT_PW, prefix="grail/r305_b", host_id="shared_host")
            _, ob = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], env_b_other, check=True)
            assert ob.get("reused") is not True, ob
            assert not os.path.exists(os.path.join(ob["mount_path"], "a.txt"))
            assert not os.path.exists(os.path.join(ob["mount_path"], "data", "a.txt"))
            ctl(["unmount", "--dataset", "ds"], env_b_other, check=True)
            _, back = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env_a, check=True)
            with open(os.path.join(back["mount_path"], "a.txt"), "r") as f:
                assert f.read() == "prefix-a"
            ctl(["unmount", "--dataset", "ds"], env_a, check=True)
        run_case("R3-05_reuse_if_owner_compares_s3_url", t_r3_05)

        # R3-06: flush --skip-owner-update must recheck ownership after flush and detect fencing
        def t_r3_06():
            env = make_env("r306", pw=RIGHT_PW)
            _, o = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env, check=True)
            open(os.path.join(o["mount_path"], "x.txt"), "w").write("data")
            # Arm hijack: rival_host promotes right after pre-flush GET owner.json returns!
            with lock: fault["hijack_on_next_owner_get"] = {"prefix": "grail/r306", "dataset": "ds"}
            rc_f, out_f = ctl(["flush", "--dataset", "ds", "--skip-owner-update"], env)
            assert rc_f == 4 and out_f.get("reason") == "fenced_after_flush", f"skip-owner-update missed fencing! rc={rc_f} out={out_f}"
            ctl(["unmount", "--dataset", "ds", "--force"], env)
        run_case("R3-06_flush_skip_owner_update_rechecks_fencing", t_r3_06)

        # R3-07: extra_fields in promote_epoch cannot overwrite core fields (epoch/owner)
        def t_r3_07():
            st7 = s3_epoch.EpochStore(s3c, "grail/r307")
            rec, _ = st7.promote_epoch("ds", "host_a", extra_fields={"epoch": 999, "owner": "evil", "custom_tag": "ok"})
            assert rec["epoch"] == 1 and rec["owner"] == "host_a" and rec.get("custom_tag") == "ok", f"core fields clobbered: {rec}"
        run_case("R3-07_extra_fields_cannot_overwrite_core_fields", t_r3_07)

        all_pass = all(v == "PASS" for v in results.values())
        print(json.dumps({"ok": all_pass, "results": results}, indent=2))
        sys.exit(0 if all_pass else 1)
    finally:
        srv.shutdown(); rc_proc.kill(); rc_proc.wait(timeout=5); shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()
