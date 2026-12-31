#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) priority-lane sync cycle & idle benchmark.

Measures:
  1. Warm priority sync cycles (n=15, 15s spacing) on:
     - patched ZeroFS (artifacts/zerofs-2.3.7-cost2-linux-x86_64, --profile mirror --cost-tuning)
     - stock ZeroFS   (bin/zerofs, --profile mirror)
     Each cycle runs: grailctl status (epoch guard) + realistic file delta write + grailctl flush --skip-owner-update.
  2. 360s (6 min) idle window on patched ZeroFS in 60s buckets to separate one-time post-flush compaction from steady-state idle ops.

Safety: <CANARY_BUCKET> ONLY, prefix rpo-<ts>/, hard cap 1500 Class A ops, full cleanup in finally.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime
import hashlib
import hmac
import http.client
import http.server
import json
import os
import secrets
import shutil
import socket
import socketserver
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(WT, "bin", "grailctl")
STOCK_ZEROFS = "./bin/zerofs"
PATCHED_ZEROFS = "./bin/zerofs-patched"
BUCKET = "<CANARY_BUCKET>"
GLOBAL_CLASS_A_CAP = 1500
N_CYCLES = 15
CYCLE_SPACING_SECS = 10
IDLE_BUCKETS = 6
IDLE_BUCKET_SECS = 60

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
        return "delete", "multi_delete"
    if method == "DELETE":
        return "delete", "delete"
    if method == "PUT":
        return "class_a", ("multipart" if "uploadId" in query else "put")
    if method == "POST":
        return "class_a", "multipart"
    if method == "GET":
        if "list-type" in query or "prefix=" in query or path.rstrip("/") in ("", f"/{BUCKET}"):
            return "class_a", "list"
        return "class_b", "get"
    if method == "HEAD":
        return "class_b", "head"
    return "class_b", "other"


class R2CountingProxy:
    def __init__(self, ak: str, sk: str, endpoint: str, bucket: str):
        self.ak, self.sk, self.bucket = ak, sk, bucket
        u = urlsplit(endpoint)
        self.host = u.netloc
        self.port = u.port or 443
        self.lock = threading.Lock()
        self.counts = {"class_a": 0, "class_b": 0, "delete": 0, "put": 0, "list": 0, "multipart": 0, "get": 0, "head": 0, "bytes_up": 0, "bytes_down": 0}
        self.http_port = free_port()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *a): pass
            def _handle(self):
                global _global_class_a
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length > 0 else b""
                if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                    chunks = []
                    while True:
                        line = self.rfile.readline().strip()
                        if not line: break
                        sz = int(line.split(b";")[0], 16)
                        if sz == 0:
                            self.rfile.readline()
                            break
                        chunks.append(self.rfile.read(sz))
                        self.rfile.readline()
                    body = b"".join(chunks)
                u2 = urlsplit(self.path)
                cls, sub = classify(self.command, u2.path, u2.query)
                if cls == "class_a":
                    with _global_lock:
                        if _global_class_a >= GLOBAL_CLASS_A_CAP:
                            self.send_response(429)
                            self.end_headers()
                            return
                        _global_class_a += 1
                hdrs = sign_r2(self.command, parent.host, u2.path, u2.query, body, dict(self.headers), parent.ak, parent.sk)
                req_path = u2.path + (f"?{u2.query}" if u2.query else "")
                ctx = ssl.create_default_context()
                conn = http.client.HTTPSConnection(parent.host, parent.port, timeout=30, context=ctx)
                try:
                    conn.request(self.command, req_path, body=body if body else None, headers=hdrs)
                    resp = conn.getresponse()
                    rbody = resp.read()
                    with parent.lock:
                        parent.counts[cls] += 1
                        if sub in parent.counts:
                            parent.counts[sub] += 1
                        parent.counts["bytes_up"] += len(body)
                        parent.counts["bytes_down"] += len(rbody)
                    self.send_response(resp.status, resp.reason)
                    for k, v in resp.getheaders():
                        if k.lower() not in ("transfer-encoding", "connection", "content-length"):
                            self.send_header(k, v)
                    self.send_header("Content-Length", str(len(rbody)))
                    self.send_header("Connection", "close")
                    self.close_connection = True
                    self.end_headers()
                    if self.command != "HEAD" and rbody:
                        self.wfile.write(rbody)
                finally:
                    conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _handle

        class Srv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = Srv(("127.0.0.1", self.http_port), Handler)
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()

    def snapshot(self):
        with self.lock:
            return dict(self.counts)

    def delta(self, prev):
        cur = self.snapshot()
        return {k: cur[k] - prev[k] for k in cur}

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


def load_r2_creds():
    """Read R2 credentials from the environment (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, GRAIL_R2_ENDPOINT)."""
    return (os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ.get("GRAIL_R2_ENDPOINT", "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"))


def r2_raw_req(method, endpoint, bucket, path, query, body, ak, sk):
    u = urlsplit(endpoint)
    full_path = f"/{bucket}/{path.lstrip('/')}" if path else f"/{bucket}"
    hdrs = sign_r2(method, u.netloc, full_path, query, body, {}, ak, sk)
    ctx = ssl.create_default_context()
    conn = http.client.HTTPSConnection(u.netloc, u.port or 443, timeout=30, context=ctx)
    try:
        conn.request(method, full_path + (f"?{query}" if query else ""), body=body if body else None, headers=hdrs)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def cleanup_prefix(endpoint, bucket, prefix, ak, sk):
    deleted = 0
    token = None
    while True:
        q = f"list-type=2&prefix={quote(prefix, safe='')}"
        if token:
            q += f"&continuation-token={quote(token, safe='')}"
        st, body = r2_raw_req("GET", endpoint, bucket, "", q, b"", ak, sk)
        if st != 200:
            break
        root = ET.fromstring(body)
        ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
        keys = [el.text for el in root.findall(".//s3:Contents/s3:Key", ns) if el.text]
        for k in keys:
            r2_raw_req("DELETE", endpoint, bucket, k, "", b"", ak, sk)
            deleted += 1
        trunc = root.find(".//s3:IsTruncated", ns)
        if trunc is not None and trunc.text == "true":
            nt = root.find(".//s3:NextContinuationToken", ns)
            token = nt.text if nt is not None else None
            if not token:
                break
        else:
            break
    return deleted


def run_ctl(args, env, timeout=120):
    p = subprocess.run([sys.executable, GRAILCTL, *args], env=env, capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError(f"grailctl {args} failed rc={p.returncode}: {p.stdout} {p.stderr}")
    return json.loads(p.stdout)


def make_env(proxy_port, prefix, zerofs_bin, reg, run_d, mnt, pw):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": "rpo-bench-host",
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
        "GRAIL_GUARD_MODE": "rootless",
        "AWS_ACCESS_KEY_ID": "proxy-ak",
        "AWS_SECRET_ACCESS_KEY": "proxy-sk",
        "ZEROFS_PASSWORD": pw,
    })
    return e


def bench_config(label, zerofs_bin, cost_tuning, run_idle, proxy, prefix, tmpdir):
    ds = f"ds-{label}"
    reg = os.path.join(tmpdir, f"reg-{label}")
    run_d = os.path.join(tmpdir, f"run-{label}")
    mnt_root = os.path.join(tmpdir, f"mnt-{label}")
    os.makedirs(reg, exist_ok=True)
    os.makedirs(run_d, exist_ok=True)
    os.makedirs(mnt_root, exist_ok=True)
    pw = "rpo-bench-pw-" + secrets.token_hex(8)
    env = make_env(proxy.http_port, f"{prefix}/{label}", zerofs_bin, reg, run_d, mnt_root, pw)

    promo_args = ["promote", "--dataset", ds, "--profile", "mirror", "--json"]
    if cost_tuning:
        promo_args.append("--cost-tuning")

    try:
        s0 = proxy.snapshot()
        res_p = run_ctl(promo_args, env)
        mnt = res_p.get("mount_path") or res_p.get("mnt") or os.path.join(mnt_root, ds)
        init_delta = proxy.delta(s0)

        # Warm-up seed (20 files + receipt + flush)
        for i in range(20):
            with open(os.path.join(mnt, f"file_{i:02d}.txt"), "wb") as f:
                f.write(os.urandom(2048))
        with open(os.path.join(mnt, ".grail-receipt.json"), "w") as f:
            json.dump({"seed": True, "files": {f"file_{i:02d}.txt": i for i in range(20)}}, f)
        run_ctl(["flush", "--dataset", ds, "--skip-owner-update", "--json"], env)
        time.sleep(2)

        cycles = []
        for idx in range(N_CYCLES):
            t_start = time.monotonic()
            snap = proxy.snapshot()
            # 1. Epoch guard status check (like grail-watch-sync)
            run_ctl(["status", "--dataset", ds, "--json"], env)
            # 2. Realistic small delta write (2 agent files + 8KB receipt update)
            with open(os.path.join(mnt, f"session_log_{idx % 5}.md"), "w") as f:
                f.write(f"cycle {idx} ts={time.time()} " + ("x" * 1024) + "\n")
            with open(os.path.join(mnt, "state_snapshot.json"), "w") as f:
                json.dump({"cycle": idx, "ts": time.time(), "payload": "y" * 2048}, f)
            with open(os.path.join(mnt, ".grail-receipt.json"), "w") as f:
                json.dump({"cycle": idx, "ts": time.time(), "pad": "z" * 8000}, f)
            # 3. Flush with --skip-owner-update
            t_fl = time.monotonic()
            run_ctl(["flush", "--dataset", ds, "--skip-owner-update", "--json"], env)
            flush_ms = round((time.monotonic() - t_fl) * 1000, 1)
            d = proxy.delta(snap)
            d["cycle"] = idx
            d["flush_ms"] = flush_ms
            cycles.append(d)
            elapsed = time.monotonic() - t_start
            if idx < N_CYCLES - 1 and elapsed < CYCLE_SPACING_SECS:
                time.sleep(CYCLE_SPACING_SECS - elapsed)

        idle_buckets = []
        if run_idle:
            for b in range(IDLE_BUCKETS):
                snap = proxy.snapshot()
                time.sleep(IDLE_BUCKET_SECS)
                d = proxy.delta(snap)
                d["bucket_min"] = f"{b}-{b+1}"
                idle_buckets.append(d)

        a_vals = [c["class_a"] for c in cycles]
        b_vals = [c["class_b"] for c in cycles]
        fl_vals = [c["flush_ms"] for c in cycles]
        return {
            "label": label,
            "cost_tuning": cost_tuning,
            "init": init_delta,
            "n_cycles": N_CYCLES,
            "cycle_spacing_secs": CYCLE_SPACING_SECS,
            "cycles": cycles,
            "class_a_values": a_vals,
            "class_a_mean": round(statistics.mean(a_vals), 3),
            "class_a_median": statistics.median(a_vals),
            "class_a_min": min(a_vals),
            "class_a_max": max(a_vals),
            "class_b_mean": round(statistics.mean(b_vals), 3),
            "class_b_median": statistics.median(b_vals),
            "flush_ms_median": round(statistics.median(fl_vals), 1),
            "idle_buckets": idle_buckets,
        }
    finally:
        try:
            run_ctl(["unmount", "--dataset", ds, "--json"], env, timeout=60)
        except Exception as e:
            print(f"[warn] unmount {ds}: {e}", file=sys.stderr)


def main():
    ak, sk, endpoint = load_r2_creds()
    ts = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    prefix = f"rpo-{ts}"
    tmpdir = _proc.mkdtemp(prefix="grail-rpo-bench-")
    proxy = R2CountingProxy(ak, sk, endpoint, BUCKET)
    report = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "bucket": BUCKET,
        "prefix": prefix,
        "results": {},
    }
    try:
        print(f"Starting live R2 priority-lane benchmark on {BUCKET}/{prefix}...", flush=True)
        r_patched = bench_config("patched", PATCHED_ZEROFS, True, True, proxy, prefix, tmpdir)
        report["results"]["patched_cost_tuning"] = r_patched
        print(
            f"[patched] n={N_CYCLES} Class A mean={r_patched['class_a_mean']} median={r_patched['class_a_median']} "
            f"vals={r_patched['class_a_values']} Class B mean={r_patched['class_b_mean']}",
            flush=True,
        )
        print(
            f"[patched idle 6x60s] A={[b['class_a'] for b in r_patched['idle_buckets']]} "
            f"B={[b['class_b'] for b in r_patched['idle_buckets']]}",
            flush=True,
        )

        r_stock = bench_config("stock", STOCK_ZEROFS, False, False, proxy, prefix, tmpdir)
        report["results"]["stock"] = r_stock
        print(
            f"[stock]   n={N_CYCLES} Class A mean={r_stock['class_a_mean']} median={r_stock['class_a_median']} "
            f"vals={r_stock['class_a_values']} Class B mean={r_stock['class_b_mean']}",
            flush=True,
        )
        report["total_proxy_counts"] = proxy.snapshot()
    finally:
        proxy.close()
        deleted = cleanup_prefix(endpoint, BUCKET, prefix + "/", ak, sk)
        # Verify 0 remaining
        st, body = r2_raw_req("GET", endpoint, BUCKET, "", f"list-type=2&prefix={quote(prefix + '/', safe='')}", b"", ak, sk)
        rem = 0
        if st == 200:
            root = ET.fromstring(body)
            ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
            rem = len(root.findall(".//s3:Contents/s3:Key", ns))
        report["cleanup"] = {"deleted_objects": deleted, "remaining_objects": rem}
        shutil.rmtree(tmpdir, ignore_errors=True)
        out_path = os.path.join(WT, "experiments", "rpo-live-r2-report.json")
        with open(out_path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Cleanup: deleted={deleted}, remaining={rem}. Report -> {out_path}", flush=True)


if __name__ == "__main__":
    with _proc.session():
        main()
