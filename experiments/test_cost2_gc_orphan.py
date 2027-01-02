#!/usr/bin/env python3
"""C2-08: Verify SlateDB GC and ZeroFS orphan sweep do NOT starve on short mounts.

Proves on real stock vs patched (--cost-tuning) ZeroFS binaries:
1. SlateDB GC executes an immediate initial tick on mount startup BEFORE sleeping for
   ZEROFS_SLATEDB_GC_INTERVAL_SECS (6h), actually deleting aged manifests on a brief 5s mount.
2. ZeroFS orphan sweep persists its last-sweep timestamp in SlateDB across remounts
   (does NOT reset to 7d on every mount): mount #1 runs the sweep (256 LISTs stock vs 1 LIST
   patched), mount #2 65s later runs 0 segment LISTs.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import _cost2  # noqa: E402
import http.client, http.server, json, os, shutil, socket, socketserver, subprocess, sys, tempfile, threading, time
import urllib.parse

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
STOCK = os.path.join(WT, "bin", "zerofs")
PATCHED = os.path.join(WT, "bin", "zerofs-patched")


def free_port() -> int:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class TrackingS3Proxy:
    def __init__(self, up: int):
        self.up = up
        self.port = free_port()
        self.lock = threading.Lock()
        self.events = []
        parent = self

        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def _f(self):
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                m = self.command.upper()
                u = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(u.query)
                pfx = (qs.get("prefix") or [""])[0]
                is_list = (m == "GET" and ("list-type" in qs or "prefix" in qs))
                is_batch_del = (m == "POST" and "delete" in u.query)
                kind = "LIST" if is_list else ("BATCH_DELETE" if is_batch_del else m)
                with parent.lock:
                    parent.events.append((round(time.monotonic(), 2), kind, pfx if is_list else u.path))
                c = http.client.HTTPConnection("127.0.0.1", parent.up, timeout=30)
                hdrs = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive", "proxy-connection", "transfer-encoding")}
                hdrs["Connection"] = "close"
                c.request(m, self.path, body=body if body else None, headers=hdrs)
                r = c.getresponse(); rb = r.read()
                self.send_response(r.status, r.reason)
                for k, v in r.getheaders():
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive", "content-length"): continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(rb))); self.send_header("Connection", "close"); self.end_headers()
                if m != "HEAD" and rb: self.wfile.write(rb)
                c.close()
            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _f
            def log_message(self, *a): pass

        class TS(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True; allow_reuse_address = True

        self.srv = TS(("127.0.0.1", self.port), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def clear(self):
        with self.lock: self.events.clear()

    def snap(self):
        with self.lock: return list(self.events)

    def stop(self):
        self.srv.shutdown(); self.srv.server_close()


def make_env(wd: str, lbl: str, zbin: str, proxy_port: int) -> dict:
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": f"h-{lbl}",
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{lbl}"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{lbl}"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{lbl}"),
        "GRAIL_ZEROFS_BIN": zbin,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": "bkt",
        "GRAIL_R2_REGION": "us-east-1",
        "GRAIL_R2_PREFIX": "grail/gctest",
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "ak123456",
        "AWS_SECRET_ACCESS_KEY": "sk123456",
        "ZEROFS_PASSWORD": "gc-orphan-test-password-123",
    })
    return e


def main() -> int:
    options, has_patched = _cost2.setup()
    engines = [("stock", STOCK, [])]
    if has_patched:
        engines.append(("patched", PATCHED, ["--cost-tuning"]))
    wd = _proc.mkdtemp(prefix="grail-cost2-gc-")
    s3 = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3, "bkt"), exist_ok=True)
    rp = free_port()
    rc = _proc.spawn(
        ["rclone", "serve", "s3", s3, "--addr", f"127.0.0.1:{rp}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", rp), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)
    px = TrackingS3Proxy(rp)
    report = {}
    try:
        # Phase 1: Mount #1 for both stock and patched, write 3 flushes (generating >=7 manifests)
        for lbl, zbin, args in engines:
            e = make_env(wd, lbl, zbin, px.port)
            ds = f"ds-{lbl}"
            px.clear()
            r = subprocess.run([CTL, "promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--json"] + args, env=e, capture_output=True, text=True, timeout=60)
            assert r.returncode == 0, (lbl, r.stdout, r.stderr)
            mnt = os.path.join(wd, f"mnt-{lbl}", ds)
            for i in range(3):
                with open(os.path.join(mnt, f"f{i}.txt"), "w") as f:
                    f.write(f"payload-{i}" * 100)
                rf = subprocess.run([CTL, "flush", "--dataset", ds, "--json"], env=e, capture_output=True, text=True, timeout=30)
                assert rf.returncode == 0, (lbl, rf.stdout, rf.stderr)
            time.sleep(2)
            ev1 = px.snap()
            seg_lists_m1 = sum(1 for _, k, p in ev1 if k == "LIST" and "/segments" in p)
            subprocess.run([CTL, "unmount", "--dataset", ds, "--json"], env=e, capture_output=True, text=True, timeout=60)
            report[lbl] = {"mount1_seg_lists": seg_lists_m1}
            print(f"  [{lbl}] mount#1: seg_lists={seg_lists_m1}")

        assert report["stock"]["mount1_seg_lists"] == 256
        if has_patched:
            assert report["patched"]["mount1_seg_lists"] == 1

        # Phase 2: Wait 65s so manifests from mount #1 age past SlateDB min_age=1m,
        # then do a brief mount #2 (5s) and verify:
        # (a) SlateDB GC ticks immediately on startup and ACTUALLY DELETES aged manifests (no starvation even with 6h interval!)
        # (b) Orphan sweep does NOT re-run on mount #2 (last_sweep timer persisted in SlateDB!)
        print("  Waiting 65s for manifests to age past SlateDB min_age=1m...")
        time.sleep(65)

        for lbl, zbin, args in engines:
            e = make_env(wd, lbl, zbin, px.port)
            ds = f"ds-{lbl}"
            vol_s3 = os.path.join(s3, "bkt", "grail", "gctest", ds)
            man_dir = os.path.join(vol_s3, "manifest")
            man_before = len(os.listdir(man_dir))
            px.clear()
            r = subprocess.run([CTL, "promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--json"] + args, env=e, capture_output=True, text=True, timeout=60)
            assert r.returncode == 0, (lbl, r.stdout, r.stderr)
            time.sleep(5)
            ev2 = px.snap()
            man_after = len(os.listdir(man_dir))
            seg_lists_m2 = sum(1 for _, k, p in ev2 if k == "LIST" and "/segments" in p)
            gc_lists_m2 = [p for _, k, p in ev2 if k == "LIST" and any(x in p for x in ("/manifest", "/compacted", "/compactions"))]
            subprocess.run([CTL, "unmount", "--dataset", ds, "--json"], env=e, capture_output=True, text=True, timeout=60)

            assert man_after < man_before, f"{lbl}: SlateDB GC did not delete aged manifests on short mount ({man_before} -> {man_after})"
            assert seg_lists_m2 == 0, f"{lbl}: orphan sweep unexpectedly re-ran on mount #2 ({seg_lists_m2} LISTs)"
            report[lbl].update({
                "mount2_manifests_before": man_before,
                "mount2_manifests_after": man_after,
                "mount2_manifests_deleted": man_before - man_after,
                "mount2_seg_lists": seg_lists_m2,
                "mount2_gc_list_count": len(gc_lists_m2),
            })
            print(f"  [{lbl}] mount#2 (5s short mount): manifests {man_before} -> {man_after} (deleted={man_before - man_after}), seg_lists={seg_lists_m2}")

        if not has_patched:
            report["patched"] = {"status": "SKIP", "reason": "patched ZeroFS build is absent"}
        _cost2.save_report(options, report)
        print("[PASS] C2-08_gc_and_orphan_timer" + ("" if has_patched else " (stock only; patched checks skipped)"))
        return 0
    finally:
        px.stop()
        rc.terminate()
        try: rc.wait(timeout=5)
        except Exception: rc.kill()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
