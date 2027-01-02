#!/usr/bin/env python3
"""C2-07: Verify ZEROFS_ORPHAN_SWEEP_SINGLE_LIST=1 paginates beyond 1,000 objects over real S3
ListObjectsV2 (MaxKeys=1000) and lists the EXACT same set of 1,250 segments across all 256 shards
as stock 256-shard sweep."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import _cost2  # noqa: E402
import http.client, http.server, json, os, shutil, socket, socketserver, subprocess, sys, tempfile, threading, time
import urllib.parse
from collections import Counter

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
STOCK_ZEROFS = os.path.join(WT, "bin", "zerofs")
PATCHED_ZEROFS = os.path.join(WT, "bin", "zerofs-patched")
N_ORPHANS = 1250  # > 1000 forces ListObjectsV2 continuation-token pagination!


def free_port() -> int:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class TrackingS3Proxy:
    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.port = free_port()
        self.lock = threading.Lock()
        self.counts = Counter()
        self.seg_gets = set()
        self.seg_list_calls = 0
        self.seg_list_tokens = 0
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def _fwd(self):
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                m = self.command.upper()
                u = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(u.query)
                with parent.lock:
                    if m == "GET" and ("list-type" in qs or "prefix" in qs):
                        parent.counts["list"] += 1
                        pfx = (qs.get("prefix") or [""])[0]
                        if "/segments" in pfx:
                            parent.seg_list_calls += 1
                            if "continuation-token" in qs:
                                parent.seg_list_tokens += 1
                    elif m == "GET":
                        parent.counts["get"] += 1
                        idx = u.path.find("/segments/")
                        if idx != -1:
                            parent.seg_gets.add(u.path[idx + 1:])
                    elif m == "PUT":
                        parent.counts["put"] += 1
                conn = http.client.HTTPConnection("127.0.0.1", parent.upstream_port, timeout=30)
                hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive", "proxy-connection", "transfer-encoding")}
                hdrs["Connection"] = "close"
                conn.request(m, self.path, body=body if body else None, headers=hdrs)
                resp = conn.getresponse()
                rbody = resp.read()
                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive", "content-length"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(rbody)))
                self.send_header("Connection", "close")
                self.end_headers()
                if m != "HEAD" and rbody:
                    self.wfile.write(rbody)
                conn.close()
            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _fwd
            def log_message(self, *a): pass

        class TSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True; allow_reuse_address = True

        self.srv = TSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def reset(self):
        with self.lock:
            self.counts.clear(); self.seg_gets.clear(); self.seg_list_calls = 0; self.seg_list_tokens = 0

    def snap(self):
        with self.lock:
            return dict(self.counts), set(self.seg_gets), self.seg_list_calls, self.seg_list_tokens

    def stop(self):
        self.srv.shutdown(); self.srv.server_close()


def seed_segments(s3_vol_root: str, n: int) -> set:
    expected = set()
    for c in range(n):
        shard = f"{c & 0xff:02x}"
        rel = f"segments/{shard}/{0:016x}/{c:016x}"
        full = os.path.join(s3_vol_root, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as f:
            f.write(b"orphan")
        expected.add(rel)
    return expected


def run_case(label: str, zerofs_bin: str, extra_args: list, wd: str, s3dir: str, proxy: TrackingS3Proxy):
    ds = f"ds-pag-{label}"
    vol_s3 = os.path.join(s3dir, "bkt", "grail", "pagtest", ds)
    expected = seed_segments(vol_s3, N_ORPHANS)
    proxy.reset()

    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": f"h-{label}",
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{label}"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{label}"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{label}"),
        "GRAIL_ZEROFS_BIN": zerofs_bin,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy.port}",
        "GRAIL_R2_BUCKET": "bkt",
        "GRAIL_R2_REGION": "us-east-1",
        "GRAIL_R2_PREFIX": "grail/pagtest",
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "ak123456",
        "AWS_SECRET_ACCESS_KEY": "sk123456",
        "ZEROFS_PASSWORD": "pag-test-password-123",
    })
    r = subprocess.run([NEW_CTL, "promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--json"] + extra_args, env=e, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, (label, r.returncode, r.stdout, r.stderr)
    t0 = time.monotonic()
    while time.monotonic() - t0 < 20:
        _, seen, _, _ = proxy.snap()
        if len(seen & expected) == N_ORPHANS:
            break
        time.sleep(0.2)
    counts, seen, seg_lists, seg_tokens = proxy.snap()
    subprocess.run([NEW_CTL, "unmount", "--dataset", ds, "--json"], env=e, capture_output=True, text=True, timeout=60)
    return expected, seen & expected, counts, seg_lists, seg_tokens


def main() -> int:
    options, has_patched = _cost2.setup()
    wd = _proc.mkdtemp(prefix="grail-cost2-pag-")
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    rc_port = free_port()
    rc_proc = _proc.spawn(
        ["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{rc_port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", rc_port), timeout=0.2).close(); break
        except OSError:
            time.sleep(0.05)
    proxy = TrackingS3Proxy(rc_port)
    try:
        exp_s, seen_s, cnt_s, lists_s, tok_s = run_case("stock", STOCK_ZEROFS, [], wd, s3dir, proxy)
        print(f"  [PAGINATION n={N_ORPHANS}] stock:   seen={len(seen_s)}/{N_ORPHANS} seg_lists={lists_s} cont_tokens={tok_s} total_lists={cnt_s.get('list')}")
        assert len(seen_s) == N_ORPHANS
        assert seen_s == exp_s, "Exact set of listed segments differed!"
        assert lists_s == 256, f"Expected 256 shard LISTs on stock, got {lists_s}"
        report = {
            "n_segments": N_ORPHANS,
            "stock": {"seen": len(seen_s), "seg_list_calls": lists_s, "continuation_tokens": tok_s, "total_lists": cnt_s.get("list")},
            "patched": {"status": "SKIP", "reason": "patched ZeroFS build is absent"},
        }
        if has_patched:
            exp_p, seen_p, cnt_p, lists_p, tok_p = run_case("patched", PATCHED_ZEROFS, ["--cost-tuning"], wd, s3dir, proxy)
            print(f"  [PAGINATION n={N_ORPHANS}] patched: seen={len(seen_p)}/{N_ORPHANS} seg_lists={lists_p} cont_tokens={tok_p} total_lists={cnt_p.get('list')}")
            assert len(seen_p) == N_ORPHANS
            assert seen_s == seen_p == exp_s, "Exact set of listed segments differed!"
            assert seen_p == exp_p, "Exact set of patched segments differed!"
            assert lists_p == 2 and tok_p == 1, f"Expected 2 paginated LIST pages (1 continuation-token) on patched, got lists={lists_p} tokens={tok_p}"
            report["exact_set_match"] = True
            report["patched"] = {"seen": len(seen_p), "seg_list_calls": lists_p, "continuation_tokens": tok_p, "total_lists": cnt_p.get("list")}
        _cost2.save_report(options, report)
        print(f"[PASS] C2-07_pagination (exact {N_ORPHANS}/{N_ORPHANS} segments; " + ("stock and patched)" if has_patched else "stock only; patched checks skipped)"))
        return 0
    finally:
        proxy.stop()
        rc_proc.terminate()
        try: rc_proc.wait(timeout=5)
        except Exception: rc_proc.kill()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
