#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) Orphan Segment Deletion Verification (Item 4).

Confirms on REAL Cloudflare R2 (prefix fencing-orphan-<ts>/) for BOTH:
  - Stock ./bin/zerofs
  - Patched bin/zerofs-patched (--cost-tuning, single LIST)
that a REAL properly sealed orphan segment is physically deleted from R2 (HEAD -> 404),
while live segments survive (HEAD -> 200) and live.bin SHA-256 matches.
Cleans up all objects under fencing-orphan-<ts>/ afterwards.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime
import hashlib
import http.client
import http.server
import json
import os
import secrets
import shutil
import socketserver
import ssl
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, quote, urlsplit

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import live_cost2_r2_hardened as H


def log(msg: str):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def r2_req(ak, sk, method, path, query="", body=b""):
    host = urlsplit(H.ENDPOINT).netloc
    ctx = ssl.create_default_context()
    hdrs = H.sign_r2(method, host, path, query, body, {}, ak, sk)
    conn = http.client.HTTPSConnection(host, 443, context=ctx, timeout=45)
    target = path + (f"?{query}" if query else "")
    conn.request(method, target, body=body if body else None, headers=hdrs)
    resp = conn.getresponse()
    rbody = b"" if method == "HEAD" else resp.read()
    conn.close()
    return resp.status, rbody


def r2_list_keys(ak, sk, prefix):
    keys = []
    token = None
    while True:
        q = f"list-type=2&prefix={quote(prefix, safe='')}"
        if token:
            q += f"&continuation-token={quote(token, safe='')}"
        st, body = r2_req(ak, sk, "GET", f"/{H.BUCKET}", q)
        assert st == 200, f"list failed: {st}"
        root = ET.fromstring(body)
        ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
        for el in root.findall(".//s3:Contents/s3:Key", ns):
            if el.text:
                keys.append(el.text)
        tr = root.find("s3:IsTruncated", ns)
        if tr is not None and tr.text == "true":
            nt = root.find("s3:NextContinuationToken", ns)
            token = nt.text if nt is not None else None
        else:
            break
    return keys


class BlockableR2Proxy:
    def __init__(self, ak, sk):
        self.ak, self.sk = ak, sk
        self.r2_host = urlsplit(H.ENDPOINT).netloc
        self.port = H.free_port()
        self.block_seg_list = False
        self.seg_lists = 0
        self.lock = threading.Lock()
        self.ssl_ctx = ssl.create_default_context()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _handle(self):
                u = urlsplit(self.path)
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                qs = dict(parse_qsl(u.query, keep_blank_values=True))
                is_list = (self.command == "GET" and ("list-type" in qs or "prefix" in qs))
                pfx = qs.get("prefix", "") if is_list else ""
                is_seg_list = is_list and ("/segments" in pfx or pfx.endswith("segments"))
                with parent.lock:
                    should_block = parent.block_seg_list and is_seg_list
                    if is_seg_list and not should_block:
                        parent.seg_lists += 1
                if should_block:
                    err = b"<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code><Message>blocked-for-test</Message></Error>"
                    self.send_response(403, "Forbidden")
                    self.send_header("Content-Type", "application/xml")
                    self.send_header("Content-Length", str(len(err)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(err)
                    return

                hdrs = H.sign_r2(self.command, parent.r2_host, u.path, u.query, body, dict(self.headers.items()), parent.ak, parent.sk)
                target = u.path + (f"?{u.query}" if u.query else "")
                conn = http.client.HTTPSConnection(parent.r2_host, 443, context=parent.ssl_ctx, timeout=45)
                conn.request(self.command, target, body=body if body else None, headers=hdrs)
                resp = conn.getresponse()
                rbody = b"" if self.command == "HEAD" else resp.read()
                self.send_response(resp.status, resp.reason)
                clen = None
                for k, v in resp.getheaders():
                    if k.lower() == "content-length":
                        clen = v
                        continue
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", clen if (self.command == "HEAD" and clen is not None) else str(len(rbody)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and rbody:
                    self.wfile.write(rbody)
                conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _handle
            def log_message(self, *a): pass

        class TSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = TSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def main() -> int:
    ak, sk = H.load_r2_creds()
    prefix = f"fencing-orphan-{int(time.time())}"
    wd = _proc.mkdtemp(prefix="grail-m8-r2-orp-")
    px = BlockableR2Proxy(ak, sk)
    try:
        log(f"Starting LIVE R2 orphan segment deletion test under {H.BUCKET}/{prefix}/")
        ds_seed = "ds-seed"
        env_seed, cfg_seed = H.make_env(wd, "seed", H.STOCK_ZEROFS, px.port, prefix, "h-seed")

        # 1. Seed live.bin with LIST segments/ blocked so last_orphan_sweep is NOT recorded
        px.block_seg_list = True
        rc, o1, e1 = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_seed, "--dataset", ds_seed, "--guard-mode", "rootless", "--profile", "mirror", "--fencing-poll-secs", "0"], env_seed)
        assert rc == 0, (rc, o1, e1)
        live_data = secrets.token_bytes(256 * 1024)
        live_sha = hashlib.sha256(live_data).hexdigest()
        with open(os.path.join(o1["mount_path"], "live.bin"), "wb") as f:
            f.write(live_data)
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_seed, "--dataset", ds_seed], env_seed)
        assert rc == 0
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_seed, "--dataset", ds_seed], env_seed)
        assert rc == 0

        seed_pfx = f"{prefix}/{ds_seed}/"
        snap_keys = r2_list_keys(ak, sk, seed_pfx)
        live_segs = sorted([k[len(seed_pfx):] for k in snap_keys if "/segments/" in k])
        assert len(live_segs) >= 1, f"Expected >=1 live seg on R2, got {snap_keys}"
        # Download pre-orphan snapshot objects into memory
        snap_objs = {}
        for k in snap_keys:
            st, body = r2_req(ak, sk, "GET", f"/{H.BUCKET}/{k}")
            assert st == 200, (k, st)
            snap_objs[k[len(seed_pfx):]] = body
        log(f"[SEED] live_segs={live_segs} ({len(snap_objs)} objects snapshotted)")

        # 2. Mount again (still blocking LIST segments/), write orphan.bin -> creates real sealed orphan segment
        rc, o2, e2 = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_seed, "--dataset", ds_seed, "--guard-mode", "rootless", "--profile", "mirror", "--fencing-poll-secs", "0"], env_seed)
        assert rc == 0, (rc, o2, e2)
        with open(os.path.join(o2["mount_path"], "orphan.bin"), "wb") as f:
            f.write(secrets.token_bytes(256 * 1024))
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_seed, "--dataset", ds_seed], env_seed)
        assert rc == 0
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_seed, "--dataset", ds_seed], env_seed)
        assert rc == 0

        all_keys_after = r2_list_keys(ak, sk, seed_pfx)
        all_segs_after = sorted([k[len(seed_pfx):] for k in all_keys_after if "/segments/" in k])
        orphan_segs = sorted(set(all_segs_after) - set(live_segs))
        assert len(orphan_segs) >= 1, f"Expected >=1 sealed orphan seg, got {all_segs_after} vs {live_segs}"
        orphan_objs = {}
        for rel in orphan_segs:
            st, body = r2_req(ak, sk, "GET", f"/{H.BUCKET}/{seed_pfx}{rel}")
            assert st == 200, (rel, st)
            orphan_objs[rel] = body
        log(f"[SEED] sealed orphan_segs={orphan_segs}")

        report = {"bucket": H.BUCKET, "prefix": prefix, "live_segs": live_segs, "orphan_segs": orphan_segs, "results": {}}

        # 3. Test BOTH stock and patched (--cost-tuning) on live R2
        for label, zbin, extra_args in [
            ("stock", H.STOCK_ZEROFS, []),
            ("patched", H.PATCHED_ZEROFS, ["--cost-tuning"]),
        ]:
            ds_cur = f"ds-{label}"
            cur_pfx = f"{prefix}/{ds_cur}/"
            # Upload pre-orphan snapshot to ds_cur
            for rel, body in snap_objs.items():
                st, _ = r2_req(ak, sk, "PUT", f"/{H.BUCKET}/{cur_pfx}{rel}", body=body)
                assert st in (200, 201), (rel, st)

            # Advance ZeroFS segment epoch past orphan epoch (2 dummy mounts with LIST segments/ blocked)
            px.block_seg_list = True
            env_adv, cfg_adv = H.make_env(wd, f"adv-{label}", H.STOCK_ZEROFS, px.port, prefix, f"h-adv-{label}")
            for _ in range(2):
                rc, _, _ = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_adv, "--dataset", ds_cur, "--guard-mode", "rootless", "--profile", "mirror", "--fencing-poll-secs", "0"], env_adv)
                assert rc == 0
                rc, _, _ = H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_adv, "--dataset", ds_cur], env_adv)
                assert rc == 0

            # Upload real sealed orphan segment(s)
            for rel, body in orphan_objs.items():
                st, _ = r2_req(ak, sk, "PUT", f"/{H.BUCKET}/{cur_pfx}{rel}", body=body)
                assert st in (200, 201), (rel, st)

            # Unblock LIST segments/ and mount with target binary
            px.block_seg_list = False
            with px.lock:
                px.seg_lists = 0
            env_t, cfg_t = H.make_env(wd, f"t-{label}", zbin, px.port, prefix, f"h-t-{label}")
            rc, ot, et = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_t, "--dataset", ds_cur, "--guard-mode", "rootless", "--profile", "mirror", "--fencing-poll-secs", "0"] + extra_args, env_t)
            assert rc == 0, (label, rc, ot, et)

            srv_log = os.path.join(wd, f"reg-t-{label}", "workspaces", ds_cur, "srv.log")
            t0 = time.monotonic()
            sweep_line = None
            while time.monotonic() - t0 < 30.0:
                if os.path.exists(srv_log):
                    for line in open(srv_log, errors="ignore").read().splitlines():
                        if "orphan sweep: scanned" in line:
                            sweep_line = line
                            break
                if sweep_line:
                    break
                time.sleep(0.3)

            got_sha = hashlib.sha256(open(os.path.join(ot["mount_path"], "live.bin"), "rb").read()).hexdigest()
            assert got_sha == live_sha, f"{label}: live.bin sha mismatch!"
            H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_t, "--dataset", ds_cur], env_t)

            with px.lock:
                seg_lists = px.seg_lists
            orphan_head_statuses = {rel: r2_req(ak, sk, "HEAD", f"/{H.BUCKET}/{cur_pfx}{rel}")[0] for rel in orphan_segs}
            live_head_statuses = {rel: r2_req(ak, sk, "HEAD", f"/{H.BUCKET}/{cur_pfx}{rel}")[0] for rel in live_segs}
            log(f"[LIVE R2 {label}] seg_lists={seg_lists} orphan_head={orphan_head_statuses} live_head={live_head_statuses} sweep_log={sweep_line!r}")

            assert sweep_line is not None, f"{label}: sweep did not complete on R2"
            assert all(v == 404 for v in orphan_head_statuses.values()), f"{label}: orphan not deleted on R2: {orphan_head_statuses}"
            assert all(v == 200 for v in live_head_statuses.values()), f"{label}: live seg missing on R2: {live_head_statuses}"
            report["results"][label] = {
                "seg_lists": seg_lists,
                "orphan_head_statuses": orphan_head_statuses,
                "live_head_statuses": live_head_statuses,
                "live_sha256_match": True,
                "sweep_log": sweep_line,
            }

        out_p = os.path.join(WT, "experiments", "m8-orphan-r2-report.json")
        with open(out_p, "w") as f:
            json.dump(report, f, indent=2)
        log(f"[PASS] LIVE R2 orphan deletion confirmed on both stock and patched -> {out_p}")
        return 0
    finally:
        px.stop()
        log(f"Cleaning up {H.BUCKET}/{prefix}/ ...")
        deleted = H.cleanup_prefix(ak, sk, H.ENDPOINT, H.BUCKET, prefix)
        left = r2_list_keys(ak, sk, "fencing-")
        log(f"Cleanup complete: deleted {deleted} objects; remaining under fencing-* = {len(left)}")
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
