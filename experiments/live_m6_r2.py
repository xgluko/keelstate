#!/usr/bin/env python3
"""M6 live R2 verification of review3 (<CANARY_BUCKET> ONLY, unique drill prefix, hard cap 4,000 Class A).
Part 1: new volume, upgrade of a 6e4b2f5-created volume, wrong password on both, reuse-if-owner,
        flush --skip-owner-update, handover back to 6e4b2f5. Per-phase proxy Class A/B + PUT counts.
Part 2: orphan sweep timing on R2 (segment LIST timestamps), interrupted sweep and following short cycles.
Never prints credentials.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, hashlib, hmac, http.client, http.server, json, os, secrets, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, parse_qs, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW = os.path.join(WT, "bin", "grailctl")
OLD = "/tmp/grail-6e4b2f5/bin/grailctl"
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib, s3_epoch

BUCKET = "<CANARY_BUCKET>"
CLASS_A_CAP = 4000
RIGHT = "right-password-" + secrets.token_hex(4)
WRONG = "wrong-password-" + secrets.token_hex(4)

def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def _hmac(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()

def sign_r2(method, host, path, query, body, extra, ak, sk, region="auto"):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz = now.strftime("%Y%m%dT%H%M%SZ"); ds = now.strftime("%Y%m%d")
    ph = hashlib.sha256(body).hexdigest()
    cq = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in sorted(parse_qsl(query, keep_blank_values=True)))
    cu = quote(path or "/", safe="/-_.~")
    hdrs = {"host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    for k, v in extra.items():
        lk = k.lower()
        if lk in ("content-type", "content-md5", "if-match", "if-none-match", "range") or lk.startswith("x-amz-"):
            if lk not in ("x-amz-date", "x-amz-content-sha256"):
                hdrs[lk] = v.strip()
    sk_ = sorted(hdrs)
    ch = "".join(f"{k}:{hdrs[k]}\n" for k in sk_)
    cr = f"{method}\n{cu}\n{cq}\n{ch}\n{';'.join(sk_)}\n{ph}"
    scope = f"{ds}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(cr.encode()).hexdigest()}"
    kd = _hmac(("AWS4" + sk).encode(), ds); kr = _hmac(kd, region); ks = _hmac(kr, "s3"); kg = _hmac(ks, "aws4_request")
    sig = hmac.new(kg, sts.encode(), hashlib.sha256).hexdigest()
    out = dict(hdrs)
    out["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={';'.join(sk_)}, Signature={sig}"
    if body: out["content-length"] = str(len(body))
    return out

def classify(method, path, query):
    if method in ("PUT", "POST"): return "A"
    if method == "DELETE": return "D"
    if method == "HEAD": return "B"
    if method == "GET":
        qs = dict(parse_qsl(query, keep_blank_values=True))
        if any(k in qs for k in ("list-type", "prefix", "delimiter", "uploads")) or path.strip("/").count("/") == 0:
            return "A"
        return "B"
    return "B"

def main():
    ak, sk, _ = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
    endpoint = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
    r2_host = urlsplit(endpoint).netloc
    prefix = f"grail/drill-m6-{int(time.time())}-{secrets.token_hex(3)}"
    assert prefix.startswith("grail/drill-m6-")
    wd = _proc.mkdtemp(prefix="grail-m6-r2-", dir="/tmp")
    p_px = fp()
    lock = threading.Lock()
    events = []  # (t, method, cls, path, list_prefix, status, latency)
    ssl_ctx = ssl.create_default_context()
    tl = threading.local()

    def conn():
        c = getattr(tl, "c", None)
        if c is None:
            c = http.client.HTTPSConnection(r2_host, timeout=15, context=ssl_ctx); tl.c = c
        return c
    def reset():
        c = getattr(tl, "c", None)
        if c:
            try: c.close()
            except Exception: pass
        tl.c = None

    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            u = urlsplit(self.path)
            if u.path.lstrip("/").split("/", 1)[0] != BUCKET:
                self.send_error(403); return
            n = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(n) if n else b""
            cls = classify(self.command, u.path, u.query)
            with lock:
                if cls == "A" and sum(1 for e in events if e[2] == "A") >= CLASS_A_CAP:
                    self.send_error(429); return
            signed = sign_r2(self.command, r2_host, u.path, u.query, body, dict(self.headers.items()), ak, sk)
            tp = u.path + (f"?{u.query}" if u.query else "")
            t0 = time.time(); resp = None; data = b""
            for a in range(3):
                try:
                    c = conn(); c.request(self.command, tp, body=body, headers=signed)
                    resp = c.getresponse(); data = resp.read(); break
                except Exception:
                    reset()
                    if a == 2:
                        self.send_error(502); return
            lat = time.time() - t0
            lp = parse_qs(u.query).get("prefix", [""])[0] if self.command == "GET" else ""
            with lock:
                events.append((t0, self.command, cls, u.path, lp, resp.status, round(lat, 3)))
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"): self.send_header(k, v)
            self.send_header("Content-Length", str(len(data))); self.end_headers()
            if self.command != "HEAD":
                try: self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError): pass
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", p_px), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    def mark():
        with lock: return len(events)
    def since(i):
        with lock: ev = events[i:]
        puts = [e for e in ev if e[1] in ("PUT", "POST")]
        seg = [e for e in ev if e[1] == "GET" and "/segments/" in e[4]]
        return {
            "A": sum(1 for e in ev if e[2] == "A"), "B": sum(1 for e in ev if e[2] == "B"),
            "PUT": len(puts),
            "PUT_owner": sum(1 for e in puts if e[3].endswith("/owner.json")),
            "PUT_manifest": sum(1 for e in puts if "/manifest/" in e[3]),
            "seg_LIST": len(seg),
            "errors": sum(1 for e in ev if e[5] >= 500),
        }

    def env_for(tag, host, pw):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host, "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg_{tag}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{tag}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{tag}"),
            "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{p_px}", "GRAIL_R2_BUCKET": BUCKET,
            "GRAIL_R2_REGION": "auto", "GRAIL_R2_PREFIX": prefix, "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "proxy-ak", "AWS_SECRET_ACCESS_KEY": "proxy-sk", "ZEROFS_PASSWORD": pw,
        })
        return e

    def ctl(binp, args, env, timeout=180):
        t0 = time.time()
        r = subprocess.run([binp] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
        try: out = json.loads(r.stdout) if r.stdout.strip() else {}
        except Exception: out = {"raw": r.stdout[-300:]}
        if isinstance(out, dict) and "error" in out: out["error"] = str(out["error"])[:300]
        return r.returncode, out, round(time.time() - t0, 2)

    s3 = s3_epoch.S3Client(endpoint, BUCKET, ak, sk, region="auto", timeout=30.0)
    def owner(ds):
        st, _, body = s3.request("GET", f"{prefix}/_grail_meta/{ds}/owner.json")
        return json.loads(body) if st == 200 else None

    def vstate(rec):
        if not rec: return "no-owner"
        if not rec.get("pw_verifier"): return "no-verifier"
        return "right" if bot_ws_lib.verify_password_verifier(rec["dataset"], RIGHT, rec["pw_salt"], rec["pw_verifier"]) else "other"

    R = {"prefix": prefix, "bucket": BUCKET, "phases": {}}
    def phase(name, fn):
        i = mark(); t0 = time.time()
        try:
            res = fn()
        except Exception as e:
            res = {"exception": repr(e)[:300]}
        time.sleep(0.3)
        res = dict(res or {}); res["ops"] = since(i); res["wall_s"] = round(time.time() - t0, 2)
        R["phases"][name] = res
        print(name, json.dumps(res, ensure_ascii=False), flush=True)
        return res

    def cleanup():
        from concurrent.futures import ThreadPoolExecutor
        deleted = 0
        def _del(k):
            for _ in range(4):
                try:
                    ds_, _, _ = s3.request("DELETE", k)
                    if ds_ in (200, 204, 404): return 1
                except Exception: time.sleep(0.5)
            return 0
        while True:
            body = None
            for _ in range(4):
                try:
                    st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": prefix + "/", "max-keys": "1000"})
                    if st == 200: break
                except Exception: time.sleep(1)
            root = ET.fromstring(body); ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
            keys = [el.text for el in root.findall(f".//{ns}Contents/{ns}Key") if el.text]
            if not keys: break
            with ThreadPoolExecutor(max_workers=12) as ex: deleted += sum(ex.map(_del, keys))
        st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": prefix + "/", "max-keys": "10"})
        root = ET.fromstring(body); ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        rem = [el.text for el in root.findall(f".//{ns}Contents/{ns}Key") if el.text]
        return {"deleted": deleted, "remaining": len(rem)}

    try:
        # ---------- Part 1 ----------
        en = env_for("new_h1", "h1", RIGHT)
        def p_new():
            rc, o, dt = ctl(NEW, ["promote", "--dataset", "newvol", "--guard-mode", "rootless", "--profile", "mirror"], en)
            if rc == 0:
                open(os.path.join(o["mount_path"], "marker.txt"), "w").write("newvol-v1")
                ctl(NEW, ["flush", "--dataset", "newvol"], en)
            rec = owner("newvol")
            return {"rc": rc, "epoch": o.get("epoch"), "verifier": vstate(rec), "promote_s": dt, "err": o.get("error")}
        phase("1a_new_volume_create_review3", p_new)

        def p_new_wrong():
            ctl(NEW, ["unmount", "--dataset", "newvol"], en)
            ew = dict(en, ZEROFS_PASSWORD=WRONG)
            rc, o, dt = ctl(NEW, ["promote", "--dataset", "newvol", "--guard-mode", "rootless"], ew)
            rec = owner("newvol")
            rc2, o2, _ = ctl(NEW, ["promote", "--dataset", "newvol", "--guard-mode", "rootless"], en)
            data = None
            if rc2 == 0:
                try: data = open(os.path.join(o2["mount_path"], "marker.txt")).read()
                except Exception as e: data = repr(e)
            return {"wrong_rc": rc, "wrong_reason": o.get("reason"), "verifier_after_wrong": vstate(rec), "epoch_after_wrong": rec and rec.get("epoch"),
                    "right_rc": rc2, "right_reason": o2.get("reason"), "data": data, "verifier_after_right": vstate(owner("newvol"))}
        phase("1b_new_volume_wrong_then_right", p_new_wrong)

        def p_reuse():
            rc, o, _ = ctl(NEW, ["promote", "--dataset", "newvol", "--guard-mode", "rootless", "--reuse-if-owner"], en)
            ew = dict(en, ZEROFS_PASSWORD=WRONG)
            rcw, ow, _ = ctl(NEW, ["promote", "--dataset", "newvol", "--guard-mode", "rootless", "--reuse-if-owner"], ew)
            return {"reuse_right_rc": rc, "reused": o.get("reused"), "reuse_wrong_rc": rcw, "reuse_wrong_reason": ow.get("reason"), "reuse_wrong_reused": ow.get("reused")}
        phase("1c_reuse_if_owner", p_reuse)

        def p_skip():
            rc, o, _ = ctl(NEW, ["flush", "--dataset", "newvol", "--skip-owner-update"], en)
            return {"rc": rc, "owner_updated": o.get("owner_updated"), "reason": o.get("reason")}
        phase("1d_flush_skip_owner_update", p_skip)
        ctl(NEW, ["unmount", "--dataset", "newvol"], en)

        # old volume created by 6e4b2f5
        eo = env_for("old_h0", "h0", RIGHT)
        def p_old_create():
            rc, o, dt = ctl(OLD, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless"], eo)
            if rc == 0:
                open(os.path.join(o["mount_path"], "marker.txt"), "w").write("oldvol-from-6e4b2f5")
                ctl(OLD, ["flush", "--dataset", "oldvol"], eo)
                ctl(OLD, ["unmount", "--dataset", "oldvol"], eo)
            rec = owner("oldvol")
            return {"rc": rc, "epoch": rec and rec.get("epoch"), "verifier": vstate(rec), "err": o.get("error")}
        phase("2a_create_with_6e4b2f5", p_old_create)

        eo1 = env_for("old_h1", "h1", RIGHT)
        def p_old_wrong():
            ew = dict(eo1, ZEROFS_PASSWORD=WRONG)
            before = owner("oldvol")
            rc, o, _ = ctl(NEW, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless"], ew)
            after = owner("oldvol")
            return {"wrong_rc": rc, "wrong_reason": o.get("reason"), "epoch_before": before and before.get("epoch"), "epoch_after": after and after.get("epoch"), "verifier_after": vstate(after)}
        phase("2b_upgrade_wrong_password", p_old_wrong)

        def p_upgrade():
            rc, o, dt = ctl(NEW, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless", "--profile", "mirror"], eo1)
            data = None
            if rc == 0:
                try: data = open(os.path.join(o["mount_path"], "marker.txt")).read()
                except Exception as e: data = repr(e)
            rec = owner("oldvol")
            return {"rc": rc, "epoch": rec and rec.get("epoch"), "verifier": vstate(rec), "data": data, "promote_s": dt, "err": o.get("error")}
        phase("2c_upgrade_6e4b2f5_to_review3", p_upgrade)

        def p_upgrade_reuse():
            rc, o, _ = ctl(NEW, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], eo1)
            rc2, o2, _ = ctl(NEW, ["flush", "--dataset", "oldvol", "--skip-owner-update"], eo1)
            return {"reuse_rc": rc, "reused": o.get("reused"), "skip_flush_rc": rc2, "skip_owner_updated": o2.get("owner_updated")}
        phase("2d_reuse_and_skip_flush_after_upgrade", p_upgrade_reuse)

        def p_second_cold():
            ctl(NEW, ["unmount", "--dataset", "oldvol"], eo1)
            rc, o, dt = ctl(NEW, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless", "--profile", "mirror"], eo1)
            ctl(NEW, ["flush", "--dataset", "oldvol"], eo1)
            ctl(NEW, ["unmount", "--dataset", "oldvol"], eo1)
            return {"rc": rc, "promote_s": dt, "verifier": vstate(owner("oldvol"))}
        phase("2e_second_cold_promote_review3_fast_verifier", p_second_cold)

        def p_handover():
            eo2 = env_for("old_h0b", "h0", RIGHT)
            rc, o, dt = ctl(OLD, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless"], eo2)
            data = None
            if rc == 0:
                try: data = open(os.path.join(o["mount_path"], "marker.txt")).read()
                except Exception as e: data = repr(e)
                open(os.path.join(o["mount_path"], "marker2.txt"), "w").write("written-by-6e4b2f5-after-handover")
                ctl(OLD, ["flush", "--dataset", "oldvol"], eo2)
                ctl(OLD, ["unmount", "--dataset", "oldvol"], eo2)
            rec = owner("oldvol")
            # and back to review3
            rc3, o3, _ = ctl(NEW, ["promote", "--dataset", "oldvol", "--guard-mode", "rootless", "--profile", "mirror"], eo1)
            d2 = None
            if rc3 == 0:
                try: d2 = open(os.path.join(o3["mount_path"], "marker2.txt")).read()
                except Exception as e: d2 = repr(e)
                ctl(NEW, ["unmount", "--dataset", "oldvol"], eo1)
            return {"old_rc": rc, "old_err": o.get("error"), "data": data, "epoch": rec and rec.get("epoch"), "verifier_after_old": vstate(rec),
                    "back_to_review3_rc": rc3, "back_reason": o3.get("reason"), "data2": d2}
        phase("2f_handover_back_to_6e4b2f5_and_return", p_handover)

        # ---------- Part 2: sweep ----------
        es = env_for("sweep_h1", "h1", RIGHT)
        def seg_lists_between(i, j=None):
            with lock: ev = events[i:j]
            return [e for e in ev if e[1] == "GET" and "/segments/" in e[4]]

        def cycle(ds, hold, kill=False, unmount_args=None):
            i = mark(); t0 = time.time()
            rc, o, dt = ctl(NEW, ["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"], es)
            t_ready = time.time()
            if rc != 0:
                return {"promote_rc": rc, "err": o.get("error")}
            time.sleep(hold)
            if kill:
                try: os.kill(int(o["pid"]), signal.SIGKILL)
                except Exception: pass
                time.sleep(0.3)
            rc_u, ou, dtu = ctl(NEW, ["unmount", "--dataset", ds] + (unmount_args or []), es)
            t_end = time.time()
            time.sleep(0.3)
            sl = seg_lists_between(i)
            first = round(sl[0][0] - t_ready, 2) if sl else None
            last = round(max(e[0] + e[6] for e in sl) - t_ready, 2) if sl else None
            return {"promote_rc": rc, "epoch": o.get("epoch"), "promote_s": dt, "hold_s": hold, "killed": kill,
                    "mounted_total_s": round(t_end - t_ready, 2), "unmount_rc": rc_u, "unmount_s": dtu,
                    "seg_LIST": len(sl), "seg_first_after_ready_s": first, "seg_last_after_ready_s": last,
                    "ops": since(i)}

        R["sweep"] = {}
        # Volume S1: let the first sweep finish (hold 12 s), then short cycles
        R["sweep"]["S1_c0_init_hold12"] = cycle("sweep1", 12.0)
        print("S1_c0", R["sweep"]["S1_c0_init_hold12"], flush=True)
        R["sweep"]["S1_c1_short"] = cycle("sweep1", 0.5)
        print("S1_c1", R["sweep"]["S1_c1_short"], flush=True)
        # Volume S2: interrupt first sweep by SIGKILL right after ready, then short cycles, then a long one
        R["sweep"]["S2_c0_init_kill_immediately"] = cycle("sweep2", 0.2, kill=True)
        print("S2_c0", R["sweep"]["S2_c0_init_kill_immediately"], flush=True)
        for k in range(1, 4):
            R["sweep"][f"S2_c{k}_short"] = cycle("sweep2", 0.5)
            print(f"S2_c{k}", R["sweep"][f"S2_c{k}_short"], flush=True)
        R["sweep"]["S2_c4_hold12"] = cycle("sweep2", 12.0)
        print("S2_c4", R["sweep"]["S2_c4_hold12"], flush=True)
        R["sweep"]["S2_c5_short_after_hold"] = cycle("sweep2", 0.5)
        print("S2_c5", R["sweep"]["S2_c5_short_after_hold"], flush=True)
        # Volume S3: normal grailctl init (includes the 3 s epoch-1 wait), then short cycle
        R["sweep"]["S3_c0_init_normal_unmount"] = cycle("sweep3", 0.0)
        print("S3_c0", R["sweep"]["S3_c0_init_normal_unmount"], flush=True)
        R["sweep"]["S3_c1_short"] = cycle("sweep3", 0.5)
        print("S3_c1", R["sweep"]["S3_c1_short"], flush=True)

        with lock:
            R["total"] = {"A": sum(1 for e in events if e[2] == "A"), "B": sum(1 for e in events if e[2] == "B")}
            lats = sorted(e[6] for e in events if e[1] == "GET" and "/segments/" in e[4])
        if lats:
            R["segment_LIST_latency_s"] = {"n": len(lats), "min": lats[0], "median": lats[len(lats)//2], "p95": lats[int(len(lats)*0.95)]}
    finally:
        # best-effort unmount everything we started
        for tag, ds in (("new_h1", "newvol"), ("old_h1", "oldvol"), ("old_h0b", "oldvol"), ("sweep_h1", "sweep1"), ("sweep_h1", "sweep2"), ("sweep_h1", "sweep3")):
            try:
                e = env_for(tag, "h1", RIGHT)
                subprocess.run([NEW, "unmount", "--dataset", ds, "--force", "--json"], env=e, capture_output=True, timeout=60)
            except Exception: pass
        try: R["cleanup"] = cleanup()
        except Exception as e: R["cleanup"] = {"error": repr(e)[:200]}
        R["timestamp_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with open(os.path.join(WT, "experiments", "m6-r2-live-report.json"), "w") as f:
            json.dump(R, f, indent=2, ensure_ascii=False)
        print("FINAL", json.dumps({k: R.get(k) for k in ("prefix", "total", "segment_LIST_latency_s", "cleanup")}, ensure_ascii=False), flush=True)
        srv.shutdown(); shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()
