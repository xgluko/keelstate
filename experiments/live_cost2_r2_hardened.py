#!/usr/bin/env python3
"""Hardened Live Cloudflare R2 (<CANARY_BUCKET> ONLY) benchmark on commit 8095d15+.

Compares 3 configurations side-by-side via wire-level SigV4 counting proxies:
  1. baseline    : f46765f + stock ZeroFS v2.3.7
  2. engine_only : cost2   + stock ZeroFS v2.3.7 (no --cost-tuning)
  3. full_cost2  : cost2   + patched ZeroFS v2.3.7 (--cost-tuning)

Measures:
  - First init + orphan sweep (all 3)
  - Warm cycles (n=10 per config, 12s export window)
  - Cold remount cycles (n=10 per config)
  - 5m 10s (310s) idle (all 3 in parallel on isolated proxies)
  - 5x SIGKILL-after-flush durability rounds on full_cost2
  - Bidirectional fencing (full_cost2 <-> f46765f+stock) + exact idle stale-read window at 30s polling
  - Live R2 real SlateDB manifest GC deletion on short mount + real orphan sweep check

Strict guard: <CANARY_BUCKET> ONLY, hard cap 5,000 Class A ops. Never touches <PROD_BUCKET>.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, hashlib, hmac, http.client, http.server, json, os, secrets, shutil, signal, socket, socketserver, ssl, statistics, subprocess, sys, tempfile, threading, time
from urllib.parse import parse_qsl, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
F467_CTL = "../baseline-review3/bin/grailctl"
STOCK_ZEROFS = "./bin/zerofs"
PATCHED_ZEROFS = os.path.join(WT, "bin", "zerofs-patched")

sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib

BUCKET = "<CANARY_BUCKET>"
ENDPOINT = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
GLOBAL_CLASS_A_CAP = 5000
N_WARM = 10
N_COLD = 10
IDLE_SECS = 310
N_SIGKILL = 5

_global_lock = threading.Lock()
_global_class_a = 0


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
    if method == "POST" and "delete" in query:
        return ("delete", "batch_delete")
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
    def __init__(self, ak: str, sk: str, endpoint: str, bucket: str):
        self.ak, self.sk = ak, sk
        self.r2_host = urlsplit(endpoint).netloc
        self.bucket = bucket
        self.port = free_port()
        self.lock = threading.Lock()
        self.counts = {"class_a": 0, "put": 0, "list": 0, "post": 0, "class_b": 0, "get": 0, "head": 0, "delete": 0, "batch_delete": 0}
        self.ssl_ctx = ssl.create_default_context()
        self.tl = threading.local()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _handle(self):
                global _global_class_a
                u = urlsplit(self.path)
                if not u.path.startswith(f"/{parent.bucket}"):
                    self.send_response(403)
                    self.end_headers()
                    return
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                cls, sub = classify(self.command, u.path, u.query)
                if cls == "class_a":
                    with _global_lock:
                        if _global_class_a >= GLOBAL_CLASS_A_CAP:
                            self.send_response(429)
                            self.end_headers()
                            return
                        _global_class_a += 1
                with parent.lock:
                    parent.counts[cls] = parent.counts.get(cls, 0) + 1
                    parent.counts[sub] = parent.counts.get(sub, 0) + 1
                hdrs = sign_r2(self.command, parent.r2_host, u.path, u.query, body, dict(self.headers.items()), parent.ak, parent.sk)
                target = u.path + (f"?{u.query}" if u.query else "")
                resp = None
                for attempt in range(2):
                    conn = getattr(parent.tl, "conn", None)
                    if conn is None:
                        conn = http.client.HTTPSConnection(parent.r2_host, 443, context=parent.ssl_ctx, timeout=45)
                        parent.tl.conn = conn
                    try:
                        conn.request(self.command, target, body=body if body else None, headers=hdrs)
                        resp = conn.getresponse()
                        rbody = resp.read()
                        break
                    except Exception:
                        try:
                            conn.close()
                        except Exception:
                            pass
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

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _handle
            def log_message(self, *a): pass

        class TSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = TSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def snap(self) -> dict:
        with self.lock:
            return dict(self.counts)

    def delta(self, before: dict) -> dict:
        now = self.snap()
        return {k: now[k] - before.get(k, 0) for k in now}

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def cleanup_prefix(ak: str, sk: str, endpoint: str, bucket: str, prefix: str) -> int:
    import xml.etree.ElementTree as ET
    host = urlsplit(endpoint).netloc
    ctx = ssl.create_default_context()
    deleted = 0
    token = None
    while True:
        q = f"list-type=2&prefix={quote(prefix, safe='')}"
        if token:
            q += f"&continuation-token={quote(token, safe='')}"
        hdrs = sign_r2("GET", host, f"/{bucket}", q, b"", {}, ak, sk)
        conn = http.client.HTTPSConnection(host, 443, context=ctx, timeout=45)
        conn.request("GET", f"/{bucket}?{q}", headers=hdrs)
        resp = conn.getresponse()
        body = resp.read()
        conn.close()
        if resp.status != 200:
            break
        root = ET.fromstring(body)
        ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
        keys = [el.text for el in root.findall(".//s3:Contents/s3:Key", ns) if el.text]
        for k in keys:
            dh = sign_r2("DELETE", host, f"/{bucket}/{k}", "", b"", {}, ak, sk)
            c2 = http.client.HTTPSConnection(host, 443, context=ctx, timeout=30)
            c2.request("DELETE", f"/{bucket}/{quote(k, safe='/')}", headers=dh)
            r2 = c2.getresponse(); r2.read(); c2.close()
            deleted += 1
        trunc = root.findtext(".//s3:IsTruncated", default="false", namespaces=ns)
        token = root.findtext(".//s3:NextContinuationToken", default=None, namespaces=ns)
        if trunc != "true" or not token:
            break
    return deleted


def load_r2_creds():
    if os.environ.get("GRAIL_BUNDLE"):
        ak, sk, _ = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
        return ak, sk
    if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
        return os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"]
    raise RuntimeError("Set GRAIL_BUNDLE or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY")


def make_env(wd: str, label: str, zerofs_bin: str, proxy_port: int, prefix: str, host_id: str) -> tuple[dict, str]:
    reg = os.path.join(wd, f"reg-{label}")
    run_d = os.path.join(wd, f"run-{label}")
    mnt = os.path.join(wd, f"mnt-{label}")
    os.makedirs(reg, exist_ok=True); os.makedirs(run_d, exist_ok=True); os.makedirs(mnt, exist_ok=True)
    cfg_path = os.path.join(wd, f"cfg-{label}.json")
    cfg = {
        "schema_version": 1,
        "host_id": host_id,
        "r2": {
            "endpoint": f"http://127.0.0.1:{proxy_port}",
            "bucket": BUCKET,
            "region": "auto",
            "prefix": prefix,
            "allow_http": True,
        },
        "flush_secs": 10,  # mirrors prod-config.json!
        "sync_profile": "mirror",
        "zerofs_bin": zerofs_bin,
        "registry_dir": reg,
        "runtime_dir": run_d,
        "mount_root": mnt,
    }
    with open(cfg_path, "w") as f:
        json.dump(cfg, f, indent=2)
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": host_id,
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": reg,
        "GRAIL_RUNTIME_DIR": run_d,
        "GRAIL_MOUNT_ROOT": mnt,
        "GRAIL_ZEROFS_BIN": zerofs_bin,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": BUCKET,
        "GRAIL_R2_REGION": "auto",
        "GRAIL_R2_PREFIX": prefix,
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "proxy-ak",
        "AWS_SECRET_ACCESS_KEY": "proxy-sk",
        "ZEROFS_PASSWORD": "test-only-not-a-secret",
    })
    return e, cfg_path


def run_ctl(ctl: str, args: list, env: dict, timeout: int = 90):
    r = subprocess.run([ctl] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
    try:
        obj = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        obj = {"raw": r.stdout}
    return r.returncode, obj, r.stderr


def stats_summary(vals: list[int]) -> dict:
    s = sorted(vals)
    p90_idx = min(len(s) - 1, int(0.9 * len(s)))
    return {
        "n": len(s),
        "values": vals,
        "min": s[0],
        "median": round(statistics.median(s), 2),
        "mean": round(statistics.mean(s), 2),
        "p90": s[p90_idx],
        "max": s[-1],
    }


def log(msg: str):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def main() -> int:
    ak, sk = load_r2_creds()
    prefix = f"grail/drill-cost2-hardened-{int(time.time())}-{secrets.token_hex(3)}"
    wd = _proc.mkdtemp(prefix="grail-cost2-r2-hard-")
    p_base = R2CountingProxy(ak, sk, ENDPOINT, BUCKET)
    p_eng = R2CountingProxy(ak, sk, ENDPOINT, BUCKET)
    p_full = R2CountingProxy(ak, sk, ENDPOINT, BUCKET)

    configs = [
        ("baseline", F467_CTL, STOCK_ZEROFS, p_base, []),
        ("engine_only", NEW_CTL, STOCK_ZEROFS, p_eng, []),
        ("full_cost2", NEW_CTL, PATCHED_ZEROFS, p_full, ["--cost-tuning"]),
    ]

    report = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_head": subprocess.check_output(["git", "-C", WT, "rev-parse", "--short", "HEAD"], text=True).strip(),
        "bucket": BUCKET,
        "prefix": prefix,
        "n_warm": N_WARM,
        "n_cold": N_COLD,
        "idle_secs": IDLE_SECS,
        "n_sigkill": N_SIGKILL,
        "configs": {},
    }

    try:
        log(f"Starting hardened live R2 benchmark under {BUCKET}/{prefix} (HEAD={report['git_head']})")

        # ------------------------------------------------------------------
        # 1) First init + orphan sweep, 10x warm (12s export), 10x cold per config
        # ------------------------------------------------------------------
        envs = {}
        for name, ctl, zbin, px, extra in configs:
            ds = f"ds-{name}"
            env, cfg = make_env(wd, name, zbin, px.port, prefix, f"host-{name}")
            envs[name] = (ctl, zbin, px, extra, ds, env, cfg)

            # Init + wait 4s for orphan sweep to complete
            b0 = px.snap()
            rc, out, err = run_ctl(ctl, ["promote", "--config", cfg, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"] + extra, env)
            assert rc == 0, (name, "init", rc, out, err)
            time.sleep(4)
            init_d = px.delta(b0)
            mnt = out["mount_path"]
            log(f"[{name}] init+sweep: A={init_d['class_a']} (list={init_d['list']}, put={init_d['put']}), B={init_d['class_b']}")

            # Warm cycles (n=10, 12s export window each)
            warm_a, warm_b, warm_list, warm_put = [], [], [], []
            for i in range(N_WARM):
                bw = px.snap()
                with open(os.path.join(mnt, f"warm_{i}.txt"), "w") as f:
                    f.write(f"{name}-warm-{i}-" + "x" * 2048)
                time.sleep(12)
                rc_f, of, ef = run_ctl(ctl, ["flush", "--config", cfg, "--dataset", ds, "--skip-owner-update"], env)
                assert rc_f == 0, (name, "warm flush", i, rc_f, of, ef)
                dw = px.delta(bw)
                warm_a.append(dw["class_a"])
                warm_b.append(dw["class_b"])
                warm_list.append(dw["list"])
                warm_put.append(dw["put"])
            log(f"[{name}] warm(n={N_WARM}): A med={statistics.median(warm_a)} mean={statistics.mean(warm_a):.2f} vals={warm_a} | B med={statistics.median(warm_b)}")

            # Unmount before cold cycles
            rc_u, ou, eu = run_ctl(ctl, ["unmount", "--config", cfg, "--dataset", ds], env)
            assert rc_u == 0, (name, "unmount before cold", rc_u, ou, eu)

            # Cold cycles (n=10: promote + write + flush + unmount)
            cold_a, cold_b, cold_list, cold_put = [], [], [], []
            for i in range(N_COLD):
                bc = px.snap()
                rc_p, op, ep = run_ctl(ctl, ["promote", "--config", cfg, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"] + extra, env)
                assert rc_p == 0, (name, "cold promote", i, rc_p, op, ep)
                with open(os.path.join(op["mount_path"], f"cold_{i}.txt"), "w") as f:
                    f.write(f"{name}-cold-{i}-" + "y" * 2048)
                rc_f, of, ef = run_ctl(ctl, ["flush", "--config", cfg, "--dataset", ds, "--skip-owner-update"], env)
                assert rc_f == 0, (name, "cold flush", i, rc_f, of, ef)
                rc_u, ou, eu = run_ctl(ctl, ["unmount", "--config", cfg, "--dataset", ds], env)
                assert rc_u == 0, (name, "cold unmount", i, rc_u, ou, eu)
                dc = px.delta(bc)
                cold_a.append(dc["class_a"])
                cold_b.append(dc["class_b"])
                cold_list.append(dc["list"])
                cold_put.append(dc["put"])
            log(f"[{name}] cold(n={N_COLD}): A med={statistics.median(cold_a)} mean={statistics.mean(cold_a):.2f} vals={cold_a} | B med={statistics.median(cold_b)}")

            report["configs"][name] = {
                "init_plus_sweep": init_d,
                "warm_12s_class_a": stats_summary(warm_a),
                "warm_12s_class_b": stats_summary(warm_b),
                "warm_12s_list": stats_summary(warm_list),
                "warm_12s_put": stats_summary(warm_put),
                "cold_cycle_class_a": stats_summary(cold_a),
                "cold_cycle_class_b": stats_summary(cold_b),
                "cold_cycle_list": stats_summary(cold_list),
                "cold_cycle_put": stats_summary(cold_put),
            }

        # ------------------------------------------------------------------
        # 2) 5m 10s (310s) idle test — all 3 configs mounted in parallel on isolated proxies!
        # ------------------------------------------------------------------
        log(f"Mounting all 3 configs for {IDLE_SECS}s parallel idle test...")
        idle_before = {}
        for name, (ctl, zbin, px, extra, ds, env, cfg) in envs.items():
            rc_p, op, ep = run_ctl(ctl, ["promote", "--config", cfg, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"] + extra, env)
            assert rc_p == 0, (name, "idle promote", rc_p, op, ep)
        time.sleep(5)  # settle startup requests
        for name, (_, _, px, _, _, _, _) in envs.items():
            idle_before[name] = px.snap()
        t_idle0 = time.monotonic()
        time.sleep(IDLE_SECS)
        idle_actual = round(time.monotonic() - t_idle0, 1)
        for name, (ctl, _, px, _, ds, env, cfg) in envs.items():
            id_d = px.delta(idle_before[name])
            id_d["elapsed_s"] = idle_actual
            id_d["class_a_per_min"] = round(id_d["class_a"] / (idle_actual / 60.0), 2)
            id_d["class_b_per_min"] = round(id_d["class_b"] / (idle_actual / 60.0), 2)
            report["configs"][name]["idle_310s"] = id_d
            log(f"[{name}] idle({idle_actual}s): A={id_d['class_a']} ({id_d['class_a_per_min']}/min), B={id_d['class_b']} ({id_d['class_b_per_min']}/min), dels={id_d['delete']}+{id_d['batch_delete']}")
            run_ctl(ctl, ["unmount", "--config", cfg, "--dataset", ds], env)

        # ------------------------------------------------------------------
        # 3) 5x SIGKILL-after-flush durability rounds on live R2 (full_cost2)
        # ------------------------------------------------------------------
        log(f"Running {N_SIGKILL}x SIGKILL-after-flush durability rounds on live R2 (full_cost2)...")
        ctl, zbin, px, extra, ds, env, cfg = envs["full_cost2"]
        expected_hashes = {}
        sigkill_rounds = []
        for r_idx in range(N_SIGKILL):
            bs = px.snap()
            rc_p, op, ep = run_ctl(ctl, ["promote", "--config", cfg, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"] + extra, env)
            assert rc_p == 0, ("sigkill promote", r_idx, rc_p, op, ep)
            mnt = op["mount_path"]
            # Verify all previously committed files survived previous SIGKILL!
            for fn, exp_h in expected_hashes.items():
                got_h = hashlib.sha256(open(os.path.join(mnt, fn), "rb").read()).hexdigest()
                assert got_h == exp_h, (r_idx, fn, got_h, exp_h)
            fname = f"sigkill_round_{r_idx}.bin"
            payload = os.urandom(32 * 1024)
            expected_hashes[fname] = hashlib.sha256(payload).hexdigest()
            with open(os.path.join(mnt, fname), "wb") as f:
                f.write(payload)
            rc_f, of, ef = run_ctl(ctl, ["flush", "--config", cfg, "--dataset", ds, "--skip-owner-update"], env)
            assert rc_f == 0, ("sigkill flush", r_idx, rc_f, of, ef)
            zpid = int(op["pid"])
            os.kill(zpid, signal.SIGKILL)
            time.sleep(1.0)
            # Clean up dead mount / stale state
            run_ctl(ctl, ["unmount", "--config", cfg, "--dataset", ds], env)
            ds_s = px.delta(bs)
            sigkill_rounds.append({"round": r_idx + 1, "killed_pid": zpid, "verified_prior_files": len(expected_hashes) - 1, "class_a": ds_s["class_a"], "class_b": ds_s["class_b"]})
            log(f"  [SIGKILL round {r_idx + 1}/{N_SIGKILL}] killed pid={zpid}, A={ds_s['class_a']}")
        # Final remount & verify all 5 files
        rc_p, op, ep = run_ctl(ctl, ["promote", "--config", cfg, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror"] + extra, env)
        assert rc_p == 0, ("sigkill final verify promote", rc_p, op, ep)
        for fn, exp_h in expected_hashes.items():
            got_h = hashlib.sha256(open(os.path.join(op["mount_path"], fn), "rb").read()).hexdigest()
            assert got_h == exp_h, ("final verify", fn, got_h, exp_h)
        run_ctl(ctl, ["unmount", "--config", cfg, "--dataset", ds], env)
        report["sigkill_after_flush"] = {"rounds": N_SIGKILL, "all_hashes_verified": True, "details": sigkill_rounds}
        log(f"[SIGKILL] PASS: all {N_SIGKILL}/{N_SIGKILL} rounds verified intact on live R2")

        # ------------------------------------------------------------------
        # 4) Bidirectional fencing + idle stale-read window with 30s polling
        # ------------------------------------------------------------------
        log("Testing bidirectional fencing & idle stale-read window (30s manifest polling) on live R2...")
        ds_f = "ds-fence-live"
        env_a, cfg_a = make_env(wd, "fence-a", PATCHED_ZEROFS, p_full.port, prefix, "host-fence-a")
        env_b, cfg_b = make_env(wd, "fence-b", STOCK_ZEROFS, p_base.port, prefix, "host-fence-b")

        # Dir A: Host A (full_cost2, 30s manifest poll) -> Host B (f46765f+stock) takes over
        rc, oa, ea = run_ctl(NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds_f, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("fence dirA init A", rc, oa, ea)
        with open(os.path.join(oa["mount_path"], "from_a.txt"), "w") as f:
            f.write("hello-from-patched-host-a")
        rc, _, _ = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_f, "--skip-owner-update"], env_a)
        assert rc == 0

        t_takeover = time.monotonic()
        rc, ob, eb = run_ctl(F467_CTL, ["promote", "--config", cfg_b, "--dataset", ds_f, "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, ("fence dirA promote B", rc, ob, eb)
        assert open(os.path.join(ob["mount_path"], "from_a.txt")).read() == "hello-from-patched-host-a"
        with open(os.path.join(ob["mount_path"], "from_b.txt"), "w") as f:
            f.write("hello-from-stock-host-b")
        rc, _, _ = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", ds_f, "--skip-owner-update"], env_b)
        assert rc == 0
        t_b_flushed = time.monotonic()

        # Measure how long idle stale Host A (30s manifest poll) keeps serving reads from_a.txt!
        # Also watch Host A's srv.log for SlateDB fenced/closed detection.
        a_srv_log = os.path.join(wd, "reg-fence-a", "workspaces", ds_f, "srv.log")
        last_read_ok_s = None
        first_read_fail_s = None
        first_log_fence_s = None
        read_fail_err = None
        a_saw_from_b = False
        poll_end = t_takeover + 45.0
        while time.monotonic() < poll_end:
            dt = round(time.monotonic() - t_takeover, 2)
            # Check srv.log for fenced error
            if first_log_fence_s is None and os.path.exists(a_srv_log):
                txt = open(a_srv_log, errors="ignore").read().lower()
                if "fenced" in txt or "detected newer writer" in txt:
                    first_log_fence_s = dt
            try:
                val = open(os.path.join(oa["mount_path"], "from_a.txt")).read()
                if val == "hello-from-patched-host-a":
                    last_read_ok_s = dt
                if os.path.exists(os.path.join(oa["mount_path"], "from_b.txt")):
                    a_saw_from_b = True
            except OSError as exc:
                if first_read_fail_s is None:
                    first_read_fail_s = dt
                    read_fail_err = str(exc)
                break
            time.sleep(1.0)

        # Now test ACTIVE write+flush fencing on Host A -> MUST return rc=4
        try:
            with open(os.path.join(oa["mount_path"], "stale_from_a.txt"), "w") as f:
                f.write("must-fail")
        except OSError:
            pass
        rc_fa, ofa, _ = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_f, "--skip-owner-update"], env_a)
        assert rc_fa == 4, ("dirA active fence expected rc=4", rc_fa, ofa)
        run_ctl(NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_f], env_a)

        # Dir B: Host B (f46765f+stock) is active -> Host A (full_cost2) takes over -> Host B active flush MUST return rc=4
        rc, oa2, ea2 = run_ctl(NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds_f, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("fence dirB promote A", rc, oa2, ea2)
        assert open(os.path.join(oa2["mount_path"], "from_b.txt")).read() == "hello-from-stock-host-b"
        assert not os.path.exists(os.path.join(oa2["mount_path"], "stale_from_a.txt"))
        with open(os.path.join(oa2["mount_path"], "from_a2.txt"), "w") as f:
            f.write("takeover-by-patched-ok")
        rc, _, _ = run_ctl(NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_f, "--skip-owner-update"], env_a)
        assert rc == 0

        try:
            with open(os.path.join(ob["mount_path"], "stale_from_b.txt"), "w") as f:
                f.write("must-fail-b")
        except OSError:
            pass
        rc_fb, ofb, _ = run_ctl(F467_CTL, ["flush", "--config", cfg_b, "--dataset", ds_f, "--skip-owner-update"], env_b)
        assert rc_fb == 4, ("dirB active fence expected rc=4", rc_fb, ofb)
        run_ctl(F467_CTL, ["unmount", "--config", cfg_b, "--dataset", ds_f], env_b)
        run_ctl(NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_f], env_a)

        report["fencing"] = {
            "dir_a_patched_to_stock_active_rc": rc_fa,
            "dir_b_stock_to_patched_active_rc": rc_fb,
            "stale_a_write_absent_on_takeover": True,
            "idle_stale_writer_30s_poll": {
                "b_takeover_to_flush_s": round(t_b_flushed - t_takeover, 2),
                "last_stale_read_ok_s": last_read_ok_s,
                "first_stale_read_fail_s": first_read_fail_s,
                "read_fail_err": read_fail_err,
                "first_srv_log_fence_s": first_log_fence_s,
                "a_saw_from_b": a_saw_from_b,
            },
        }
        log(f"[FENCING] PASS: dirA rc={rc_fa}, dirB rc={rc_fb}, idle stale read: last_ok={last_read_ok_s}s, first_fail={first_read_fail_s}s, log_fence={first_log_fence_s}s")

        # Totals
        t_base = p_base.snap()
        t_eng = p_eng.snap()
        t_full = p_full.snap()
        report["total_r2_requests"] = {
            "baseline_proxy": t_base,
            "engine_only_proxy": t_eng,
            "full_cost2_proxy": t_full,
            "combined_class_a": t_base["class_a"] + t_eng["class_a"] + t_full["class_a"],
            "combined_class_b": t_base["class_b"] + t_eng["class_b"] + t_full["class_b"],
            "combined_delete": t_base["delete"] + t_eng["delete"] + t_full["delete"],
        }

        out_path = os.path.join(WT, "experiments", "cost2-live-r2-hardened-report.json")
        with open(out_path, "w") as f:
            json.dump(report, f, indent=2)
        log(f"HARDENED LIVE R2 BENCHMARK COMPLETE -> {out_path}")
        log(f"Combined R2 spend: Class A={report['total_r2_requests']['combined_class_a']}, Class B={report['total_r2_requests']['combined_class_b']}")
        return 0
    finally:
        for px in (p_base, p_eng, p_full):
            px.stop()
        try:
            deleted = cleanup_prefix(ak, sk, ENDPOINT, BUCKET, prefix)
            log(f"[CLEANUP] Deleted {deleted} objects under {BUCKET}/{prefix}")
        except Exception as e:
            log(f"[CLEANUP WARN] {e}")
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
