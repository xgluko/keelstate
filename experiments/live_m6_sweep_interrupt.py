#!/usr/bin/env python3
"""M6 live R2: orphan sweep interrupted by SIGKILL mid-sweep, then short graceful cycles (<CANARY_BUCKET> only)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, hashlib, hmac, http.client, http.server, json, os, secrets, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, parse_qs, quote, urlsplit
WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib, s3_epoch
BUCKET = "<CANARY_BUCKET>"; CAP = 1500
def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p
def _h(k, m): return hmac.new(k, m.encode(), hashlib.sha256).digest()
def sign(method, host, path, query, body, extra, ak, sk):
    now = datetime.datetime.now(datetime.timezone.utc); amz = now.strftime("%Y%m%dT%H%M%SZ"); ds = now.strftime("%Y%m%d")
    ph = hashlib.sha256(body).hexdigest()
    cq = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in sorted(parse_qsl(query, keep_blank_values=True)))
    hdrs = {"host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    for k, v in extra.items():
        lk = k.lower()
        if (lk in ("content-type", "content-md5", "if-match", "if-none-match", "range") or lk.startswith("x-amz-")) and lk not in ("x-amz-date", "x-amz-content-sha256"):
            hdrs[lk] = v.strip()
    ks = sorted(hdrs); ch = "".join(f"{k}:{hdrs[k]}\n" for k in ks)
    cr = f"{method}\n{quote(path or '/', safe='/-_.~')}\n{cq}\n{ch}\n{';'.join(ks)}\n{ph}"
    scope = f"{ds}/auto/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(cr.encode()).hexdigest()}"
    kg = _h(_h(_h(_h(("AWS4" + sk).encode(), ds), "auto"), "s3"), "aws4_request")
    out = dict(hdrs); out["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={';'.join(ks)}, Signature={hmac.new(kg, sts.encode(), hashlib.sha256).hexdigest()}"
    if body: out["content-length"] = str(len(body))
    return out
def cls(m, p, q):
    if m in ("PUT", "POST"): return "A"
    if m == "GET":
        qs = dict(parse_qsl(q, keep_blank_values=True))
        return "A" if any(k in qs for k in ("list-type", "prefix", "delimiter", "uploads")) else "B"
    return "B" if m != "DELETE" else "D"

def main():
    ak, sk, _ = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
    endpoint = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"; host = urlsplit(endpoint).netloc
    prefix = f"grail/drill-m6s-{int(time.time())}-{secrets.token_hex(3)}"
    wd = _proc.mkdtemp(prefix="grail-m6s-", dir="/tmp"); port = fp()
    lock = threading.Lock(); ev = []; ctx = ssl.create_default_context(); tl = threading.local()
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            u = urlsplit(self.path)
            if u.path.lstrip("/").split("/", 1)[0] != BUCKET: self.send_error(403); return
            n = int(self.headers.get("Content-Length", "0") or 0); body = self.rfile.read(n) if n else b""
            c0 = cls(self.command, u.path, u.query)
            with lock:
                if c0 == "A" and sum(1 for e in ev if e[1] == "A") >= CAP: self.send_error(429); return
            sg = sign(self.command, host, u.path, u.query, body, dict(self.headers.items()), ak, sk)
            tp = u.path + (f"?{u.query}" if u.query else ""); t0 = time.time(); resp = None
            for a in range(3):
                try:
                    c = getattr(tl, "c", None)
                    if c is None: c = http.client.HTTPSConnection(host, timeout=15, context=ctx); tl.c = c
                    c.request(self.command, tp, body=body, headers=sg); resp = c.getresponse(); data = resp.read(); break
                except Exception:
                    try: tl.c.close()
                    except Exception: pass
                    tl.c = None
                    if a == 2: self.send_error(502); return
            lp = parse_qs(u.query).get("prefix", [""])[0] if self.command == "GET" else ""
            with lock: ev.append((t0, c0, self.command, lp, resp.status, time.time() - t0))
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"): self.send_header(k, v)
            self.send_header("Content-Length", str(len(data))); self.end_headers()
            if self.command != "HEAD":
                try: self.wfile.write(data)
                except Exception: pass
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", port), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    env.update({"GRAIL_HOST_ID": "h1", "GRAIL_R2_CONFIG": "none", "GRAIL_REGISTRY_DIR": f"{wd}/reg", "GRAIL_RUNTIME_DIR": f"{wd}/run", "GRAIL_MOUNT_ROOT": f"{wd}/mnt",
                "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{port}", "GRAIL_R2_BUCKET": BUCKET, "GRAIL_R2_REGION": "auto", "GRAIL_R2_PREFIX": prefix, "GRAIL_ALLOW_HTTP": "true",
                "AWS_ACCESS_KEY_ID": "proxy-ak", "AWS_SECRET_ACCESS_KEY": "proxy-sk", "ZEROFS_PASSWORD": "sweep-password-" + secrets.token_hex(3)})
    def ctl(args):
        r = subprocess.run([NEW] + args + ["--json"], env=env, capture_output=True, text=True, timeout=180)
        return r.returncode, (json.loads(r.stdout) if r.stdout.strip() else {})
    def mark():
        with lock: return len(ev)
    def segs(i):
        with lock: return [e for e in ev[i:] if e[2] == "GET" and "/segments/" in e[3]]
    def totalA():
        with lock: return sum(1 for e in ev if e[1] == "A")
    R = {"prefix": prefix, "cycles": {}}
    ds = "swi"
    def cycle(name, hold=0.3, kill_after_segs=None, kill_immediately=False):
        i = mark(); rc, o = ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"])
        tr = time.time(); killed = False
        if rc == 0:
            if kill_immediately:
                os.kill(int(o["pid"]), signal.SIGKILL); killed = True
            elif kill_after_segs is not None:
                t0 = time.time()
                while len(segs(i)) < kill_after_segs and time.time() - t0 < 30: time.sleep(0.02)
                os.kill(int(o["pid"]), signal.SIGKILL); killed = True
            else:
                time.sleep(hold)
            time.sleep(0.2)
            rcu, _ = ctl(["unmount", "--dataset", ds])
        time.sleep(0.3)
        s = segs(i)
        R["cycles"][name] = {"promote_rc": rc, "epoch": o.get("epoch"), "killed": killed, "mounted_s": round(time.time() - tr, 2),
                             "seg_LIST": len(s), "seg_first_after_ready_s": round(s[0][0] - tr, 2) if s else None,
                             "seg_last_after_ready_s": round(max(e[0] + e[5] for e in s) - tr, 2) if s else None, "cum_A": totalA()}
        print(name, R["cycles"][name], flush=True)
    s3 = s3_epoch.S3Client(endpoint, BUCKET, ak, sk, region="auto", timeout=30.0)
    try:
        cycle("c0_init_kill_immediately", kill_immediately=True)
        cycle("c1_kill_mid_sweep", kill_after_segs=80)
        for k in range(2, 5):
            cycle(f"c{k}_short_graceful", hold=0.3)
    finally:
        try: subprocess.run([NEW, "unmount", "--dataset", ds, "--force", "--json"], env=env, capture_output=True, timeout=60)
        except Exception: pass
        deleted = 0
        try:
            while True:
                st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": prefix + "/", "max-keys": "1000"})
                root = ET.fromstring(body); ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
                keys = [e.text for e in root.findall(f".//{ns}Contents/{ns}Key") if e.text]
                if not keys: break
                for k in keys:
                    s3.request("DELETE", k); deleted += 1
            st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": prefix + "/", "max-keys": "10"})
            root = ET.fromstring(body); ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
            rem = len([e.text for e in root.findall(f".//{ns}Contents/{ns}Key") if e.text])
            R["cleanup"] = {"deleted": deleted, "remaining": rem}
        except Exception as e:
            R["cleanup"] = {"error": repr(e)[:200]}
        R["total_A"] = totalA()
        with lock:
            lats = sorted(e[5] for e in ev if e[2] == "GET" and "/segments/" in e[3])
        if lats: R["seg_LIST_latency_s"] = {"n": len(lats), "median": round(lats[len(lats)//2], 3), "p95": round(lats[int(len(lats)*0.95)], 3)}
        R["timestamp_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with open(os.path.join(WT, "experiments", "m6-r2-sweep-interrupt-report.json"), "w") as f: json.dump(R, f, indent=2)
        print("FINAL", json.dumps({k: R.get(k) for k in ("prefix", "total_A", "seg_LIST_latency_s", "cleanup")}), flush=True)
        srv.shutdown(); shutil.rmtree(wd, ignore_errors=True)
if __name__ == "__main__":
    with _proc.session():
        main()
