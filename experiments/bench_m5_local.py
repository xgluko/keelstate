#!/usr/bin/env python3
"""M5 Local Ground-Truth Benchmark: 20 cold + 20 warm mirror cycles + 6e4b2f5 undercount gap check."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import http.client, http.server, json, math, os, shutil, socket, sqlite3, statistics, subprocess, sys, tempfile, threading, time
from urllib.parse import urlsplit, parse_qs

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
OLD_CTL = "./bin/grailctl"
sys.path.insert(0, os.path.join(WT, "lib"))
import r2_usage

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
        "undercount_count_a": sum(1 for r in rows if r["err_a"] < 0),
    }

def main():
    wd = _proc.mkdtemp(prefix="grail-m5-bench-")
    s3dir = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    p_rc, p_px = fp(), fp()
    rc = _proc.spawn(["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{p_rc}", "--auth-key", "ak123456,sk123456"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", p_rc), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)

    lock = threading.Lock()
    counts = {"class_a": 0, "class_b": 0, "delete": 0}

    def classify(method, path, query):
        if method in ("PUT", "POST"): return "class_a"
        if method == "DELETE": return "delete"
        if method == "HEAD": return "class_b"
        if method == "GET":
            q = parse_qs(query)
            if any(k in q for k in ("list-type", "prefix", "delimiter", "uploads")) or path.strip("/").count("/") == 0:
                return "class_a"
            return "class_b"
        return "class_b"

    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def _p(self):
            clen = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(clen) if clen > 0 else b""
            u = urlsplit(self.path)
            cls = classify(self.command, u.path, u.query)
            conn = http.client.HTTPConnection("127.0.0.1", p_rc, timeout=30)
            hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive")}
            conn.request(self.command, self.path, body=body, headers=hdrs)
            resp = conn.getresponse()
            data = resp.read()
            with lock:
                counts[cls] += 1
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in ("transfer-encoding", "connection"):
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            conn.close()
        do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _p

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", p_px), H)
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
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "ak123456", "AWS_SECRET_ACCESS_KEY": "sk123456",
            "ZEROFS_PASSWORD": "good-password-12345",
        })
        return e

    def snap():
        with lock:
            return dict(counts)

    def u_of(env, ds):
        u = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        return {"class_a": u["class_a"], "class_b": u["class_b"]}

    def ctl(binp, args, env):
        r = subprocess.run([binp] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60, check=True)
        return json.loads(r.stdout)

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

    try:
        # 1. Seed new volume & wait briefly so initial 256-prefix orphan sweep completes once
        env_new = make_env("m5new")
        o0 = ctl(NEW_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env_new)
        write_batch(o0["mount_path"], "seed")
        ctl(NEW_CTL, ["flush", "--dataset", "ds"], env_new)
        time.sleep(1.0)
        ctl(NEW_CTL, ["unmount", "--dataset", "ds"], env_new)

        # 2. 20 COLD mirror cycles
        cold_rows = []
        for i in range(20):
            p0 = snap(); l0 = u_of(env_new, "ds")
            o = ctl(NEW_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env_new)
            write_batch(o["mount_path"], f"cold_{i}")
            ctl(NEW_CTL, ["flush", "--dataset", "ds"], env_new)
            ctl(NEW_CTL, ["unmount", "--dataset", "ds"], env_new)
            p1 = snap(); l1 = u_of(env_new, "ds")
            pa = p1["class_a"] - p0["class_a"]; pb = p1["class_b"] - p0["class_b"]
            la = l1["class_a"] - l0["class_a"]; lb = l1["class_b"] - l0["class_b"]
            cold_rows.append({"i": i, "proxy_a": pa, "proxy_b": pb, "ledger_a": la, "ledger_b": lb, "err_a": la - pa, "err_b": lb - pb})

        # 3. 20 WARM mirror cycles
        o_w = ctl(NEW_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env_new)
        time.sleep(0.3)
        warm_rows = []
        for i in range(20):
            p0 = snap(); l0 = u_of(env_new, "ds")
            o = ctl(NEW_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], env_new)
            assert o.get("reused") is True
            write_batch(o["mount_path"], f"warm_{i}")
            ctl(NEW_CTL, ["flush", "--dataset", "ds", "--skip-owner-update"], env_new)
            time.sleep(0.2)
            p1 = snap(); l1 = u_of(env_new, "ds")
            pa = p1["class_a"] - p0["class_a"]; pb = p1["class_b"] - p0["class_b"]
            la = l1["class_a"] - l0["class_a"]; lb = l1["class_b"] - l0["class_b"]
            warm_rows.append({"i": i, "proxy_a": pa, "proxy_b": pb, "ledger_a": la, "ledger_b": lb, "err_a": la - pa, "err_b": lb - pb})
        ctl(NEW_CTL, ["unmount", "--dataset", "ds"], env_new)

        # 4. 3 COLD cycles on 6e4b2f5 (production baseline gap check)
        env_old = make_env("m5old")
        o_old0 = ctl(OLD_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless"], env_old)
        write_batch(o_old0["mount_path"], "old_seed")
        ctl(OLD_CTL, ["flush", "--dataset", "ds"], env_old)
        time.sleep(1.0)
        ctl(OLD_CTL, ["unmount", "--dataset", "ds"], env_old)
        old_rows = []
        for i in range(3):
            p0 = snap(); l0 = u_of(env_old, "ds")
            o = ctl(OLD_CTL, ["promote", "--dataset", "ds", "--guard-mode", "rootless"], env_old)
            write_batch(o["mount_path"], f"old_{i}")
            ctl(OLD_CTL, ["flush", "--dataset", "ds"], env_old)
            p_pre_u = snap(); l_pre_u = u_of(env_old, "ds")
            ctl(OLD_CTL, ["unmount", "--dataset", "ds"], env_old)
            p1 = snap(); l1 = u_of(env_old, "ds")
            pa = p1["class_a"] - p0["class_a"]; pb = p1["class_b"] - p0["class_b"]
            la = l1["class_a"] - l0["class_a"]; lb = l1["class_b"] - l0["class_b"]
            old_rows.append({
                "i": i, "proxy_a": pa, "proxy_b": pb, "ledger_a": la, "ledger_b": lb,
                "err_a": la - pa, "err_b": lb - pb,
                "unmount_proxy_a": p1["class_a"] - p_pre_u["class_a"],
                "unmount_ledger_a": l1["class_a"] - l_pre_u["class_a"],
            })

        out = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cold_20": summarize(cold_rows),
            "warm_20": summarize(warm_rows),
            "baseline_6e4b2f5_3": {"summary": summarize(old_rows), "rows": old_rows},
        }
        with open(os.path.join(WT, "experiments", "m5-local-bench-report.json"), "w") as f:
            json.dump(out, f, indent=2)
        print(json.dumps(out, indent=2))
    finally:
        srv.shutdown()
        rc.kill(); rc.wait(timeout=5)
        shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()
