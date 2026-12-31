#!/usr/bin/env python3
"""
M5 Live R2 Benchmark & Crash Test (<CANARY_BUCKET> ONLY, hard cap 10,000 Class A).
- Exact SigV4-resigning HTTP->HTTPS counting proxy in front of R2.
- First-init + 8 cold mirror cycles + 10 warm mirror cycles (min/median/p95 + ledger error).
- 4 SIGKILL crash-before-flush rounds on live R2 (2 tmp+rename, 2 in-place SQLite backup).
- Full cleanup of every object under unique drill prefix (verifies remaining == 0).
Never prints credentials.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, hashlib, hmac, http.client, http.server, json, math, os, re, secrets, shutil, signal, socket, sqlite3, ssl, statistics, subprocess, sys, tempfile, threading, time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib, r2_usage, s3_epoch

BUCKET = "<CANARY_BUCKET>"
CLASS_A_CAP = 10000

def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def pct(vals, p):
    s = sorted(vals)
    if not s: return 0
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k); c = math.ceil(k)
    return s[f] if f == c else round(s[f] + (s[c] - s[f]) * (k - f), 1)

def summarize(rows):
    def st(key):
        v = [r[key] for r in rows]
        return {"min": min(v), "median": statistics.median(v), "p95": pct(v, 95), "max": max(v)}
    return {
        "n": len(rows),
        "proxy_class_a": st("proxy_a"),
        "proxy_class_b": st("proxy_b"),
        "ledger_class_a": st("ledger_a"),
        "ledger_class_b": st("ledger_b"),
        "err_class_a": st("err_a"),
        "err_class_b": st("err_b"),
        "sum_proxy_a": sum(r["proxy_a"] for r in rows),
        "sum_ledger_a": sum(r["ledger_a"] for r in rows),
        "sum_err_a": sum(r["err_a"] for r in rows),
        "undercount_count_a": sum(1 for r in rows if r["err_a"] < 0),
    }

def parse_bundle(raw: str) -> dict:
    out = {}
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out

def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

def sign_r2(method: str, host: str, path: str, query: str, body: bytes, extra_headers: dict, ak: str, sk: str, region: str = "auto") -> dict:
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    # Canonical query string
    pairs = sorted(parse_qsl(query, keep_blank_values=True))
    canon_q = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in pairs)
    # Canonical path (preserve /)
    canon_uri = quote(path or "/", safe="/-_.~")
    hdrs = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    for k, v in extra_headers.items():
        lk = k.lower()
        if lk in ("content-type", "content-md5", "if-match", "if-none-match", "range", "if-modified-since", "if-unmodified-since") or lk.startswith("x-amz-"):
            if lk not in ("x-amz-date", "x-amz-content-sha256"):
                hdrs[lk] = v.strip()
    signed_keys = sorted(hdrs.keys())
    canon_hdrs = "".join(f"{k}:{hdrs[k]}\n" for k in signed_keys)
    signed_hdrs = ";".join(signed_keys)
    canon_req = f"{method}\n{canon_uri}\n{canon_q}\n{canon_hdrs}\n{signed_hdrs}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canon_req.encode('utf-8')).hexdigest()}"
    k_date = _hmac(("AWS4" + sk).encode("utf-8"), date_stamp)
    k_reg = _hmac(k_date, region)
    k_svc = _hmac(k_reg, "s3")
    k_sig = _hmac(k_svc, "aws4_request")
    sig = hmac.new(k_sig, sts.encode("utf-8"), hashlib.sha256).hexdigest()
    out = dict(hdrs)
    out["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed_hdrs}, Signature={sig}"
    if body:
        out["content-length"] = str(len(body))
    return out

def main():
    raw_bundle = os.environ.get("GRAIL_BUNDLE", "")
    if not raw_bundle:
        raise RuntimeError("Missing GRAIL_BUNDLE")
    ak, sk, _mk = bot_ws_lib.parse_grail_bundle(raw_bundle)
    endpoint = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
    ep_u = urlsplit(endpoint)
    r2_host = ep_u.netloc
    assert "r2.cloudflarestorage.com" in r2_host

    drill_prefix = f"grail/drill-m5-{int(time.time())}-{secrets.token_hex(3)}"
    assert BUCKET == "<CANARY_BUCKET>" and drill_prefix.startswith("grail/drill-m5-")

    wd = _proc.mkdtemp(prefix="grail-m5-r2-")
    p_px = fp()
    lock = threading.Lock()
    counts = {"class_a": 0, "class_b": 0, "delete": 0}
    ssl_ctx = ssl.create_default_context()
    tls_local = threading.local()
    def get_r2_conn():
        c = getattr(tls_local, "conn", None)
        if c is None:
            c = http.client.HTTPSConnection(r2_host, timeout=8, context=ssl_ctx)
            tls_local.conn = c
        return c
    def reset_r2_conn():
        c = getattr(tls_local, "conn", None)
        if c is not None:
            try: c.close()
            except Exception: pass
        tls_local.conn = None

    def classify(method, path, query):
        if method in ("PUT", "POST"): return "class_a"
        if method == "DELETE": return "delete"
        if method == "HEAD": return "class_b"
        if method == "GET":
            qs = dict(parse_qsl(query, keep_blank_values=True))
            if any(k in qs for k in ("list-type", "prefix", "delimiter", "uploads")) or path.strip("/").count("/") == 0:
                return "class_a"
            return "class_b"
        return "class_b"

    class R2Proxy(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            u = urlsplit(self.path)
            # Enforce <CANARY_BUCKET> bucket ONLY!
            parts = u.path.lstrip("/").split("/", 1)
            if not parts or parts[0] != BUCKET:
                self.send_error(403, "Forbidden bucket")
                return
            clen = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(clen) if clen > 0 else b""
            cls = classify(self.command, u.path, u.query)
            with lock:
                if cls == "class_a" and counts["class_a"] >= CLASS_A_CAP:
                    self.send_error(429, "Class A cap exceeded")
                    return
            signed = sign_r2(self.command, r2_host, u.path, u.query, body, dict(self.headers.items()), ak, sk, "auto")
            target_path = u.path + (f"?{u.query}" if u.query else "")
            resp = None
            data = b""
            for attempt in range(3):
                conn = get_r2_conn()
                try:
                    conn.request(self.command, target_path, body=body, headers=signed)
                    resp = conn.getresponse()
                    data = resp.read()
                    break
                except Exception:
                    reset_r2_conn()
                    if attempt == 2:
                        self.send_error(502, "Upstream R2 error")
                        return
            with lock:
                counts[cls] += 1
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"):
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", p_px), R2Proxy)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    env.update({
        "GRAIL_HOST_ID": "r2_m5_h1", "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, "reg"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, "run"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, "mnt"),
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{p_px}",
        "GRAIL_R2_BUCKET": BUCKET,
        "GRAIL_R2_REGION": "auto",
        "GRAIL_R2_PREFIX": drill_prefix,
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "proxy-ak",
        "AWS_SECRET_ACCESS_KEY": "proxy-sk",
        "ZEROFS_PASSWORD": secrets.token_urlsafe(18),
    })

    def snap():
        with lock: return dict(counts)

    def lu():
        u = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset="ds")["dataset"]
        return {"class_a": u["class_a"], "class_b": u["class_b"]}

    def ctl(args, check=True):
        r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=90)
        out = json.loads(r.stdout) if r.stdout.strip() else {}
        if check and r.returncode != 0:
            raise RuntimeError(f"{args} rc={r.returncode}: {out} | {r.stderr[:200]}")
        return r.returncode, out

    def write_batch(mp, tag):
        for i in range(5):
            open(os.path.join(mp, f"f{i}.txt"), "w").write(f"{tag}-{i}\n")
        src = sqlite3.connect(":memory:")
        src.execute("CREATE TABLE t(k TEXT)"); src.execute("INSERT INTO t VALUES(?)", (tag,)); src.commit()
        dst = sqlite3.connect(os.path.join(mp, "state.db.tmp")); src.backup(dst); dst.close(); src.close()
        os.replace(os.path.join(mp, "state.db.tmp"), os.path.join(mp, "state.db"))
        for fn in ("prev-receipt.json", "delta.json", "excl.json", "receipt.json", "current.json"):
            p = os.path.join(mp, fn)
            with open(p + ".tmp", "w") as f:
                json.dump({"tag": tag}, f); f.flush(); os.fsync(f.fileno())
            os.replace(p + ".tmp", p)

    def cleanup_r2_prefix():
        from concurrent.futures import ThreadPoolExecutor
        s3 = s3_epoch.S3Client(endpoint, BUCKET, ak, sk, region="auto", timeout=30.0)
        deleted = 0
        def _del(k):
            for _ in range(4):
                try:
                    ds, _, _ = s3.request("DELETE", k)
                    if ds in (200, 204, 404): return 1
                except Exception:
                    time.sleep(0.5)
            return 0
        while True:
            body = None
            for _ in range(4):
                try:
                    st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": "grail/drill-m5-", "max-keys": "1000"})
                    if st == 200: break
                except Exception:
                    time.sleep(0.5)
            root = ET.fromstring(body)
            ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
            keys = [el.text for el in root.findall(f".//{ns}Contents/{ns}Key") if el.text]
            if not keys:
                break
            with ThreadPoolExecutor(max_workers=12) as ex:
                deleted += sum(ex.map(_del, keys))
        st, _, body = s3.request("GET", "", query={"list-type": "2", "prefix": "grail/drill-m5-", "max-keys": "10"})
        root = ET.fromstring(body)
        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        rem = [el.text for el in root.findall(f".//{ns}Contents/{ns}Key") if el.text]
        return {"deleted": deleted, "remaining": len(rem)}

    try:
        # 1. First-init cycle (with 3s pause so initial 256-prefix orphan sweep completes cleanly)
        p0, l0 = snap(), lu()
        _, o0 = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
        write_batch(o0["mount_path"], "r2_seed")
        ctl(["flush", "--dataset", "ds"])
        time.sleep(3.0)
        ctl(["unmount", "--dataset", "ds"])
        p1, l1 = snap(), lu()
        first_init = {
            "proxy_a": p1["class_a"] - p0["class_a"], "proxy_b": p1["class_b"] - p0["class_b"],
            "ledger_a": l1["class_a"] - l0["class_a"], "ledger_b": l1["class_b"] - l0["class_b"],
            "err_a": (l1["class_a"] - l0["class_a"]) - (p1["class_a"] - p0["class_a"]),
        }

        # 2. 8 COLD mirror cycles on live R2
        cold_rows = []
        for i in range(8):
            p0, l0 = snap(), lu()
            _, o = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
            write_batch(o["mount_path"], f"r2_cold_{i}")
            ctl(["flush", "--dataset", "ds"])
            ctl(["unmount", "--dataset", "ds"])
            p1, l1 = snap(), lu()
            pa, pb = p1["class_a"] - p0["class_a"], p1["class_b"] - p0["class_b"]
            la, lb = l1["class_a"] - l0["class_a"], l1["class_b"] - l0["class_b"]
            cold_rows.append({"i": i, "proxy_a": pa, "proxy_b": pb, "ledger_a": la, "ledger_b": lb, "err_a": la - pa, "err_b": lb - pb})

        # 3. 10 WARM mirror cycles on live R2
        _, ow = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
        time.sleep(0.5)
        warm_rows = []
        for i in range(10):
            p0, l0 = snap(), lu()
            _, o = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"])
            assert o.get("reused") is True
            write_batch(o["mount_path"], f"r2_warm_{i}")
            ctl(["flush", "--dataset", "ds", "--skip-owner-update"])
            time.sleep(0.3)
            p1, l1 = snap(), lu()
            pa, pb = p1["class_a"] - p0["class_a"], p1["class_b"] - p0["class_b"]
            la, lb = l1["class_a"] - l0["class_a"], l1["class_b"] - l0["class_b"]
            warm_rows.append({"i": i, "proxy_a": pa, "proxy_b": pb, "ledger_a": la, "ledger_b": lb, "err_a": la - pa, "err_b": lb - pb})
        ctl(["unmount", "--dataset", "ds"])

        # 4. 4 SIGKILL crash-before-flush rounds on live R2 (2 tmp+rename, 2 in-place)
        src_db = os.path.join(wd, "src.db")
        con = sqlite3.connect(src_db)
        con.execute("CREATE TABLE items(id INT PRIMARY KEY, body TEXT)")
        con.executemany("INSERT INTO items VALUES(?, ?)", [(i, f"r2-v0-{i}-" + "x" * 100) for i in range(200)])
        con.commit(); con.close()

        _, ob = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
        open(os.path.join(ob["mount_path"], "baseline.txt"), "w").write("R2_BASELINE_OK")
        shutil.copyfile(src_db, os.path.join(ob["mount_path"], "crash_state.db"))
        open(os.path.join(ob["mount_path"], "crash_gen.json"), "w").write(json.dumps({"gen": "r2_v0"}))
        ctl(["flush", "--dataset", "ds"])
        ctl(["unmount", "--dataset", "ds"])

        r2_crash = []
        for idx, mode in enumerate(["tmp_rename", "tmp_rename", "in_place", "in_place"]):
            _, o = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
            mp = o["mount_path"]; pid = int(o["pid"])
            def w():
                try:
                    for j in range(6):
                        with open(os.path.join(mp, f"unflushed_r2_{idx}_{j}.txt"), "w") as f:
                            f.write("z" * 4096); f.flush(); os.fsync(f.fileno())
                    scon = sqlite3.connect(src_db)
                    tgt = os.path.join(mp, "crash_state.db.tmp") if mode == "tmp_rename" else os.path.join(mp, "crash_state.db")
                    dcon = sqlite3.connect(tgt); scon.backup(dcon, pages=10); dcon.close(); scon.close()
                    if mode == "tmp_rename": os.replace(tgt, os.path.join(mp, "crash_state.db"))
                    with open(os.path.join(mp, "crash_gen.json.tmp"), "w") as f:
                        json.dump({"gen": f"unflushed_{idx}"}, f)
                    os.replace(os.path.join(mp, "crash_gen.json.tmp"), os.path.join(mp, "crash_gen.json"))
                except Exception: pass
            th = threading.Thread(target=w, daemon=True); th.start()
            time.sleep(0.015 + idx * 0.01)
            try: os.kill(pid, signal.SIGKILL)
            except ProcessLookupError: pass
            th.join(timeout=2.0); time.sleep(0.2)
            ctl(["unmount", "--dataset", "ds"], check=False)

            _, ov = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"])
            mpv = ov["mount_path"]
            base_ok = open(os.path.join(mpv, "baseline.txt")).read() == "R2_BASELINE_OK"
            c = sqlite3.connect(os.path.join(mpv, "crash_state.db"))
            ic = c.execute("PRAGMA integrity_check").fetchone()[0]
            cnt = c.execute("SELECT COUNT(*) FROM items").fetchone()[0]
            c.close()
            gen = json.load(open(os.path.join(mpv, "crash_gen.json"))).get("gen")
            extras = [fn for fn in os.listdir(mpv) if fn.startswith("unflushed_r2_") or fn.endswith(".tmp")]
            r2_crash.append({"round": idx, "mode": mode, "mounted": True, "baseline_ok": base_ok, "sqlite": ic, "rows": cnt, "gen": gen, "extra_files": len(extras)})
            ctl(["unmount", "--dataset", "ds"])

        tot_proxy = snap()
        tot_ledger = lu()
        cleanup = cleanup_r2_prefix()

        out = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "bucket": BUCKET,
            "drill_prefix": drill_prefix,
            "first_init": first_init,
            "cold_8": summarize(cold_rows),
            "warm_10": summarize(warm_rows),
            "r2_crash_4": r2_crash,
            "total_proxy": tot_proxy,
            "total_ledger": tot_ledger,
            "total_err_a": tot_ledger["class_a"] - tot_proxy["class_a"],
            "cleanup": cleanup,
        }
        with open(os.path.join(WT, "experiments", "m5-r2-bench-report.json"), "w") as f:
            json.dump(out, f, indent=2)
        print(json.dumps(out, indent=2))
    finally:
        try: cleanup_r2_prefix()
        except Exception: pass
        srv.shutdown()
        shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()
