#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) before/after benchmark & compatibility verification for cost2.

Measures exact wire-level R2 Class A (PUT, LIST) & Class B (GET, HEAD) counts via a local
SigV4 re-signing proxy to <CANARY_BUCKET> under unique prefix grail/drill-cost2-<ts>-<hex>.
Hard cap: 3,000 Class A ops. Never touches <PROD_BUCKET>. Never prints secrets.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, hashlib, hmac, http.client, http.server, json, os, secrets, shutil, socket, socketserver, ssl, subprocess, sys, tempfile, threading, time
from urllib.parse import parse_qsl, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
F467_CTL = "../baseline-review3/bin/grailctl"
STOCK_ZEROFS = "./bin/zerofs"
PATCHED_ZEROFS = os.path.join(WT, "bin", "zerofs-patched")

sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib, s3_epoch

BUCKET = "<CANARY_BUCKET>"
ENDPOINT = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
CLASS_A_CAP = 3000


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sign_r2(method, host, path, query, body, extra, ak, sk, region="auto"):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz = now.strftime("%Y%m%dT%H%M%SZ")
    ds = now.strftime("%Y%m%d")
    ph = hashlib.sha256(body).hexdigest()
    cq = "&".join(
        f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}"
        for k, v in sorted(parse_qsl(query, keep_blank_values=True))
    )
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
    kd = _hmac(("AWS4" + sk).encode(), ds)
    kr = _hmac(kd, region)
    ks = _hmac(kr, "s3")
    kg = _hmac(ks, "aws4_request")
    sig = hmac.new(kg, sts.encode(), hashlib.sha256).hexdigest()
    out = dict(hdrs)
    out["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={';'.join(sk_)}, Signature={sig}"
    if body:
        out["content-length"] = str(len(body))
    return out


def classify(method: str, path: str, query: str):
    if method in ("PUT", "POST"):
        return ("class_a", "put" if method == "PUT" else "post")
    if method == "DELETE":
        return ("delete", "delete")
    if method == "HEAD":
        return ("class_b", "head")
    if method == "GET":
        qs = dict(parse_qsl(query, keep_blank_values=True))
        if any(k in qs for k in ("list-type", "prefix", "delimiter", "uploads")) or path.strip("/").count("/") == 0:
            return ("class_a", "list")
        return ("class_b", "get")
    return ("class_b", "other")


class R2CountingProxy:
    def __init__(self, ak: str, sk: str, endpoint: str, bucket: str, cap_a: int):
        self.ak, self.sk = ak, sk
        self.r2_host = urlsplit(endpoint).netloc
        self.bucket = bucket
        self.cap_a = cap_a
        self.port = free_port()
        self.lock = threading.Lock()
        self.counts = {"class_a": 0, "put": 0, "list": 0, "post": 0, "class_b": 0, "get": 0, "head": 0, "delete": 0}
        self.ssl_ctx = ssl.create_default_context()
        self.tl = threading.local()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _handle(self):
                u = urlsplit(self.path)
                # Strict bucket guard: refuse anything outside <CANARY_BUCKET>!
                if not u.path.startswith(f"/{parent.bucket}"):
                    self.send_response(403)
                    self.end_headers()
                    return
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                cls, sub = classify(self.command, u.path, u.query)
                with parent.lock:
                    if cls == "class_a" and parent.counts["class_a"] >= parent.cap_a:
                        self.send_response(429)
                        self.end_headers()
                        return
                    parent.counts[cls] += 1
                    parent.counts[sub] = parent.counts.get(sub, 0) + 1
                hdrs = sign_r2(self.command, parent.r2_host, u.path, u.query, body, dict(self.headers.items()), parent.ak, parent.sk)
                target = u.path + (f"?{u.query}" if u.query else "")
                resp = None
                for attempt in range(2):
                    conn = getattr(parent.tl, "conn", None)
                    if conn is None:
                        conn = http.client.HTTPSConnection(parent.r2_host, 443, timeout=30, context=parent.ssl_ctx)
                        parent.tl.conn = conn
                    try:
                        conn.request(self.command, target, body=body if body else None, headers=hdrs)
                        resp = conn.getresponse()
                        rbody = resp.read()
                        break
                    except Exception:
                        try: conn.close()
                        except Exception: pass
                        parent.tl.conn = None
                        if attempt == 1:
                            self.send_response(502)
                            self.end_headers()
                            return
                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive", "content-length"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(rbody)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and rbody:
                    self.wfile.write(rbody)

            do_GET = _handle
            do_PUT = _handle
            do_POST = _handle
            do_HEAD = _handle
            do_DELETE = _handle

            def log_message(self, *a):
                pass

        class ThreadedSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = ThreadedSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def snap(self) -> dict:
        with self.lock:
            return dict(self.counts)

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def diff(a: dict, b: dict) -> dict:
    return {k: int(b.get(k, 0)) - int(a.get(k, 0)) for k in ("class_a", "put", "list", "class_b", "get", "head", "delete")}


def run_ctl(ctl: str, args: list, env: dict, timeout: int = 120):
    r = subprocess.run([ctl] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw": r.stdout}
    return r.returncode, out, r.stderr


def cleanup_prefix(ak: str, sk: str, endpoint: str, bucket: str, prefix: str) -> int:
    cli = s3_epoch.S3Client(endpoint=endpoint, bucket=bucket, access_key=ak, secret_key=sk, region="auto")
    deleted = 0
    token = None
    while True:
        q = {"list-type": "2", "prefix": prefix}
        if token:
            q["continuation-token"] = token
        st, _, body = cli.request("GET", "", query=q)
        if st != 200:
            break
        import xml.etree.ElementTree as ET
        root = ET.fromstring(body)
        ns = {"s3": root.tag.split("}")[0].strip("{")} if "}" in root.tag else {}
        tag_k = "s3:Key" if ns else "Key"
        tag_c = "s3:Contents" if ns else "Contents"
        tag_t = "s3:NextContinuationToken" if ns else "NextContinuationToken"
        keys = [c.find(tag_k, ns).text for c in root.findall(tag_c, ns) if c.find(tag_k, ns) is not None]
        for k in keys:
            cli.request("DELETE", k)
            deleted += 1
        nt = root.find(tag_t, ns)
        if nt is not None and nt.text:
            token = nt.text
        else:
            break
    return deleted


def main() -> int:
    ak, sk, mk = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
    prefix = f"grail/drill-cost2-{int(time.time())}-{secrets.token_hex(3)}"
    assert BUCKET == "<CANARY_BUCKET>" and prefix.startswith("grail/drill-cost2-")
    wd = _proc.mkdtemp(prefix="grail-cost2-r2-", dir="/tmp")
    proxy = R2CountingProxy(ak, sk, ENDPOINT, BUCKET, CLASS_A_CAP)
    pw = "cost2-r2-pw-" + secrets.token_hex(6)

    def make_cfg_and_env(tag: str, zerofs_bin: str):
        reg = os.path.join(wd, f"reg-{tag}")
        rt = os.path.join(wd, f"run-{tag}")
        mnt = os.path.join(wd, f"mnt-{tag}")
        cfg_path = os.path.join(wd, f"cfg-{tag}.json")
        # Prod-like config with top-level flush_secs=10 (reproduces live prod bug on f46765f!)
        with open(cfg_path, "w") as f:
            json.dump({
                "schema_version": 1,
                "host_id": f"drill-{tag}",
                "registry_dir": reg,
                "runtime_dir": rt,
                "mount_root": mnt,
                "zerofs_bin": zerofs_bin,
                "r2": {
                    "endpoint": f"http://127.0.0.1:{proxy.port}",
                    "bucket": BUCKET,
                    "prefix": prefix,
                    "region": "auto",
                    "allow_http": True,
                },
                "flush_secs": 10,
            }, f)
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_R2_CONFIG": "none",
            "AWS_ACCESS_KEY_ID": ak,
            "AWS_SECRET_ACCESS_KEY": sk,
            "ZEROFS_PASSWORD": pw,
        })
        return cfg_path, e

    report = {
        "bucket": BUCKET,
        "prefix": prefix,
        "class_a_cap": CLASS_A_CAP,
        "before_f46765f_stock": {},
        "after_cost2_patched": {},
        "compat_and_fencing": {},
    }

    try:
        # ================= BEFORE: f46765f + stock ZeroFS (prod-like flush_secs=10, mirror) =================
        cfg_b, env_b = make_cfg_and_env("before", STOCK_ZEROFS)
        s0 = proxy.snap()
        rc, o, err = run_ctl(F467_CTL, ["promote", "--config", cfg_b, "--dataset", "ds-before", "--guard-mode", "rootless", "--profile", "mirror"], env_b)
        assert rc == 0, (rc, o, err)
        mp = o["mount_path"]
        open(os.path.join(mp, "init.txt"), "w").write("before-init")
        rc, _, err = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", "ds-before", "--skip-owner-update"], env_b)
        assert rc == 0, err
        time.sleep(8)  # allow startup sweep to complete on R2
        s1 = proxy.snap()
        report["before_f46765f_stock"]["first_init"] = diff(s0, s1)
        print("[R2 BEFORE] first_init:", report["before_f46765f_stock"]["first_init"])

        # 65s idle measurement
        si0 = proxy.snap()
        time.sleep(65)
        si1 = proxy.snap()
        report["before_f46765f_stock"]["idle_65s"] = diff(si0, si1)
        print("[R2 BEFORE] idle_65s:", report["before_f46765f_stock"]["idle_65s"])

        # 3 warm sync cycles simulating 12s export (writes file, waits 12s across 10s periodic flush tick, writes receipt+ptr, flushes)
        warm_before = []
        for i in range(3):
            w0 = proxy.snap()
            open(os.path.join(mp, f"file_{i}.txt"), "w").write(f"payload-{i}-" + "x" * 4096)
            time.sleep(12)  # simulates FUSE scan duration crossing flush_secs=10
            open(os.path.join(mp, ".receipt.json"), "w").write(json.dumps({"gen": i, "pad": "y" * 8192}))
            rc, _, err = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", "ds-before", "--skip-owner-update"], env_b)
            assert rc == 0, err
            w1 = proxy.snap()
            warm_before.append(diff(w0, w1))
        report["before_f46765f_stock"]["warm_12s_cycles"] = warm_before
        print("[R2 BEFORE] warm_12s_cycles (n=3):", [x["class_a"] for x in warm_before])

        rc, _, _ = run_ctl(F467_CTL, ["unmount", "--config", cfg_b, "--dataset", "ds-before"], env_b)
        assert rc == 0

        # 3 cold remount sync cycles
        cold_before = []
        for i in range(3):
            c0 = proxy.snap()
            rc, o, err = run_ctl(F467_CTL, ["promote", "--config", cfg_b, "--dataset", "ds-before", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], env_b)
            assert rc == 0, (rc, o, err)
            open(os.path.join(o["mount_path"], f"cold_{i}.txt"), "w").write(f"cold-{i}")
            rc, _, err = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", "ds-before", "--skip-owner-update"], env_b)
            assert rc == 0, err
            rc, _, err = run_ctl(F467_CTL, ["unmount", "--config", cfg_b, "--dataset", "ds-before"], env_b)
            assert rc == 0, err
            c1 = proxy.snap()
            cold_before.append(diff(c0, c1))
        report["before_f46765f_stock"]["cold_cycles"] = cold_before
        print("[R2 BEFORE] cold_cycles (n=3):", [x["class_a"] for x in cold_before])

        # ================= AFTER: cost2 + patched ZeroFS (prod-like flush_secs=10, mirror + --cost-tuning) =================
        cfg_a, env_a = make_cfg_and_env("after", PATCHED_ZEROFS)
        a0 = proxy.snap()
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--config", cfg_a, "--dataset", "ds-after", "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, (rc, o, err)
        mp_a = o["mount_path"]
        open(os.path.join(mp_a, "init.txt"), "w").write("after-init")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", "ds-after", "--skip-owner-update"], env_a)
        assert rc == 0, err
        time.sleep(8)
        a1 = proxy.snap()
        report["after_cost2_patched"]["first_init"] = diff(a0, a1)
        print("[R2 AFTER]  first_init:", report["after_cost2_patched"]["first_init"])

        # 65s idle measurement
        ai0 = proxy.snap()
        time.sleep(65)
        ai1 = proxy.snap()
        report["after_cost2_patched"]["idle_65s"] = diff(ai0, ai1)
        print("[R2 AFTER]  idle_65s:", report["after_cost2_patched"]["idle_65s"])

        # 3 warm sync cycles simulating same 12s export (now mirror flush_secs=300!)
        warm_after = []
        for i in range(3):
            w0 = proxy.snap()
            open(os.path.join(mp_a, f"file_{i}.txt"), "w").write(f"payload-{i}-" + "x" * 4096)
            time.sleep(12)
            open(os.path.join(mp_a, ".receipt.json"), "w").write(json.dumps({"gen": i, "pad": "y" * 8192}))
            rc, _, err = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", "ds-after", "--skip-owner-update"], env_a)
            assert rc == 0, err
            w1 = proxy.snap()
            warm_after.append(diff(w0, w1))
        report["after_cost2_patched"]["warm_12s_cycles"] = warm_after
        print("[R2 AFTER]  warm_12s_cycles (n=3):", [x["class_a"] for x in warm_after])

        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", "ds-after"], env_a)
        assert rc == 0

        # 3 cold remount sync cycles (with cached compat marker!)
        cold_after = []
        for i in range(3):
            c0 = proxy.snap()
            rc, o, err = run_ctl(NEW_CTL, ["promote", "--config", cfg_a, "--dataset", "ds-after", "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--reuse-if-owner"], env_a)
            assert rc == 0, (rc, o, err)
            open(os.path.join(o["mount_path"], f"cold_{i}.txt"), "w").write(f"cold-{i}")
            rc, _, err = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", "ds-after", "--skip-owner-update"], env_a)
            assert rc == 0, err
            rc, _, err = run_ctl(NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", "ds-after"], env_a)
            assert rc == 0, err
            c1 = proxy.snap()
            cold_after.append(diff(c0, c1))
        report["after_cost2_patched"]["cold_cycles"] = cold_after
        print("[R2 AFTER]  cold_cycles (n=3):", [x["class_a"] for x in cold_after])

        # ================= LIVE R2 TWO-WAY COMPAT & ACTIVE FENCING =================
        # Handover ds-after (created by cost2+patched) -> f46765f+stock -> verify -> write -> handover back to cost2+patched + active fence!
        rc, ob, err = run_ctl(F467_CTL, ["promote", "--config", cfg_b, "--dataset", "ds-after", "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, (rc, ob, err)
        assert open(os.path.join(ob["mount_path"], "init.txt")).read() == "after-init"
        assert open(os.path.join(ob["mount_path"], "cold_2.txt")).read() == "cold-2"
        open(os.path.join(ob["mount_path"], "from_f467.txt"), "w").write("stock-handover-ok")
        rc, _, err = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", "ds-after"], env_b)
        assert rc == 0, err
        rc, _, _ = run_ctl(F467_CTL, ["unmount", "--config", cfg_b, "--dataset", "ds-after"], env_b)
        assert rc == 0

        rc, oa, err = run_ctl(NEW_CTL, ["promote", "--config", cfg_a, "--dataset", "ds-after", "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, (rc, oa, err)
        assert open(os.path.join(oa["mount_path"], "from_f467.txt")).read() == "stock-handover-ok"

        # Active fencing on live R2: while Host A is mounted with manifest_poll=30s, Host B promotes -> Host A flush MUST fail with rc=4!
        rc, ob2, err = run_ctl(F467_CTL, ["promote", "--config", cfg_b, "--dataset", "ds-after", "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, (rc, ob2, err)
        try:
            open(os.path.join(oa["mount_path"], "stale.txt"), "w").write("must-fence")
        except OSError:
            pass
        rc_fa, ofa, _ = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", "ds-after", "--skip-owner-update"], env_a)
        assert rc_fa == 4, (rc_fa, ofa)
        run_ctl(NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", "ds-after"], env_a)
        run_ctl(F467_CTL, ["unmount", "--config", cfg_b, "--dataset", "ds-after"], env_b)

        report["compat_and_fencing"] = {
            "two_way_patched_to_f467_stock_and_back": "PASS",
            "live_r2_active_fencing_rc4": "PASS",
        }
        report["total_proxy_counts"] = proxy.snap()
        print("[R2 COMPAT+FENCING] PASS | total proxy counts:", report["total_proxy_counts"])

        out_path = os.path.join(WT, "experiments", "cost2-live-r2-report.json")
        with open(out_path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"LIVE R2 BENCHMARK COMPLETE -> {out_path}")
        return 0
    finally:
        proxy.stop()
        try:
            deleted = cleanup_prefix(ak, sk, ENDPOINT, BUCKET, prefix)
            print(f"[CLEANUP] Deleted {deleted} objects under {BUCKET}/{prefix}")
        except Exception as e:
            print(f"[CLEANUP WARN] {e}", file=sys.stderr)
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
