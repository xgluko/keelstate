#!/usr/bin/env python3
"""M8 Orphan Segment Deletion Verification (Item 4).

Creates a REAL, properly sealed ZeroFS segment that is genuinely orphaned
(valid encrypted segment object & directory, sealed in an earlier epoch,
absent from SlateDB segcount/extent pointers), then runs orphan sweep on:
  1. Stock bin/zerofs
  2. Patched artifacts/zerofs-2.3.7-cost2-linux-x86_64 (--cost-tuning, single LIST)

Asserts for BOTH binaries:
  - The sealed orphan segment receives an S3 DELETE and is removed from S3.
  - All live segments survive untouched.
  - Live data (live.bin) reads back with identical SHA-256.
  - A malformed/unverifiable dummy segment is safely refused (explaining M7).
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib
import http.client
import http.server
import json
import os
import secrets
import shutil
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from collections import Counter

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")
STOCK_ZEROFS = "./bin/zerofs"
PATCHED_ZEROFS = "./bin/zerofs-patched"
EXPECTED_PATCHED_SHA = "712b3070b12bad01869740a68ce66d3017d3352ac4d5147707cfadefcb1960fa"


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class ControllingS3Proxy:
    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.port = free_port()
        self.lock = threading.Lock()
        self.block_seg_list = False
        self.counts = Counter()
        self.seg_list_calls = 0
        self.deleted_paths = []
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _fwd(self):
                n = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(n) if n > 0 else b""
                m = self.command.upper()
                u = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(u.query, keep_blank_values=True)
                is_list = (m == "GET" and ("list-type" in qs or "prefix" in qs))
                pfx = (qs.get("prefix") or [""])[0] if is_list else ""

                with parent.lock:
                    should_block = parent.block_seg_list and is_list and ("/segments" in pfx or pfx.endswith("segments"))
                    if not should_block:
                        if is_list:
                            parent.counts["list"] += 1
                            if "/segments" in pfx or pfx.endswith("segments"):
                                parent.seg_list_calls += 1
                        elif m == "DELETE":
                            parent.counts["delete"] += 1
                            parent.deleted_paths.append(u.path)
                        elif m == "POST" and "delete" in qs:
                            parent.counts["delete"] += 1
                            parent.deleted_paths.append(body.decode("utf-8", errors="ignore"))
                        elif m == "GET":
                            parent.counts["get"] += 1
                        elif m == "PUT":
                            parent.counts["put"] += 1

                if should_block:
                    err = b"<?xml version=\"1.0\"?><Error><Code>InternalError</Code><Message>blocked-for-test</Message></Error>"
                    self.send_response(403, "Forbidden")
                    self.send_header("Content-Type", "application/xml")
                    self.send_header("Content-Length", str(len(err)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(err)
                    return

                conn = http.client.HTTPConnection("127.0.0.1", parent.upstream_port, timeout=30)
                hdrs = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("connection", "keep-alive", "proxy-connection", "transfer-encoding", "accept-encoding")
                }
                hdrs["Connection"] = "close"
                conn.request(m, self.path, body=body if body else None, headers=hdrs)
                resp = conn.getresponse()
                rbody = b"" if m == "HEAD" else resp.read()
                self.send_response(resp.status, resp.reason)
                clen = None
                for k, v in resp.getheaders():
                    if k.lower() == "content-length":
                        clen = v
                        continue
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", clen if (m == "HEAD" and clen is not None) else str(len(rbody)))
                self.send_header("Connection", "close")
                self.end_headers()
                if m != "HEAD" and rbody:
                    self.wfile.write(rbody)
                conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _fwd

            def log_message(self, *a):
                pass

        class TSrv(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = TSrv(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def reset(self):
        with self.lock:
            self.counts.clear()
            self.seg_list_calls = 0
            self.deleted_paths.clear()

    def snap(self):
        with self.lock:
            return dict(self.counts), self.seg_list_calls, list(self.deleted_paths)

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def list_segment_relpaths(vol_s3: str) -> set:
    seg_root = os.path.join(vol_s3, "segments")
    out = set()
    if not os.path.isdir(seg_root):
        return out
    for dirpath, _, filenames in os.walk(seg_root):
        for fn in filenames:
            full = os.path.join(dirpath, fn)
            out.add(os.path.relpath(full, vol_s3))
    return out


def make_env(wd: str, tag: str, zerofs_bin: str, proxy_port: int) -> dict:
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": f"h-{tag}",
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{tag}"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{tag}"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{tag}"),
        "GRAIL_ZEROFS_BIN": zerofs_bin,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": "bkt",
        "GRAIL_R2_REGION": "us-east-1",
        "GRAIL_R2_PREFIX": "grail/orphantest",
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "ak123456",
        "AWS_SECRET_ACCESS_KEY": "sk123456",
        "ZEROFS_PASSWORD": "orphan-test-password-12345",
    })
    return e


def run_ctl(args: list, env: dict) -> dict:
    r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, f"grailctl {args} failed rc={r.returncode}\nstdout={r.stdout}\nstderr={r.stderr}"
    return json.loads(r.stdout)


def main() -> int:
    assert os.path.exists(STOCK_ZEROFS), f"Missing {STOCK_ZEROFS}"
    assert os.path.exists(PATCHED_ZEROFS), f"Missing {PATCHED_ZEROFS}"
    got_sha = sha256_file(PATCHED_ZEROFS)
    assert got_sha == EXPECTED_PATCHED_SHA, f"Patched sha mismatch: {got_sha} != {EXPECTED_PATCHED_SHA}"

    wd = _proc.mkdtemp(prefix="grail-m8-orphan-")
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    rc_port = free_port()
    rc_proc = _proc.spawn(
        [shutil.which("rclone") or "rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{rc_port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", rc_port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)

    proxy = ControllingS3Proxy(rc_port)
    try:
        ds_seed = "ds-orphan"
        vol_seed = os.path.join(s3dir, "bkt", "grail", "orphantest", ds_seed)

        # Phase 1: Initialize volume with LIST segments/ blocked so last_orphan_sweep is NOT recorded.
        proxy.block_seg_list = True
        env_seed = make_env(wd, "seed", STOCK_ZEROFS, proxy.port)
        o1 = run_ctl(["promote", "--dataset", ds_seed, "--guard-mode", "rootless", "--profile", "mirror"], env_seed)
        live_data = secrets.token_bytes(256 * 1024)
        live_sha = hashlib.sha256(live_data).hexdigest()
        with open(os.path.join(o1["mount_path"], "live.bin"), "wb") as f:
            f.write(live_data)
        run_ctl(["flush", "--dataset", ds_seed], env_seed)
        run_ctl(["unmount", "--dataset", ds_seed], env_seed)

        live_segs = list_segment_relpaths(vol_seed)
        assert len(live_segs) >= 1, f"Expected >=1 live segment after 256KiB write+flush, got {live_segs}"
        print(f"  [SEED] live_segs={sorted(live_segs)}")

        # Snapshot pre-orphan S3 state (both dataset prefix and _grail_meta)
        snap_vol = os.path.join(wd, "snap_vol")
        snap_meta = os.path.join(wd, "snap_meta")
        shutil.copytree(vol_seed, snap_vol)
        meta_src = os.path.join(s3dir, "bkt", "grail", "orphantest", "_grail_meta", ds_seed)
        shutil.copytree(meta_src, snap_meta)

        # Phase 2: Mount again (still blocking LIST segments/), write orphan.bin + flush -> creates real sealed segment(s)
        o2 = run_ctl(["promote", "--dataset", ds_seed, "--guard-mode", "rootless", "--profile", "mirror"], env_seed)
        with open(os.path.join(o2["mount_path"], "orphan.bin"), "wb") as f:
            f.write(secrets.token_bytes(256 * 1024))
        run_ctl(["flush", "--dataset", ds_seed], env_seed)
        run_ctl(["unmount", "--dataset", ds_seed], env_seed)

        all_segs_after = list_segment_relpaths(vol_seed)
        orphan_segs = sorted(all_segs_after - live_segs)
        assert len(orphan_segs) >= 1, f"Expected >=1 newly sealed orphan segment, got {all_segs_after} vs {live_segs}"
        print(f"  [SEED] sealed orphan_segs={orphan_segs}")

        # Save the real sealed orphan segment bytes
        orphan_bytes = {}
        for rel in orphan_segs:
            with open(os.path.join(vol_seed, rel), "rb") as f:
                orphan_bytes[rel] = f.read()

        # Phase 3: Test BOTH stock and patched binaries on identical restored snapshots
        report = {
            "live_segments": sorted(live_segs),
            "sealed_orphan_segments": orphan_segs,
            "patched_sha256": got_sha,
            "results": {},
        }

        for label, zbin, extra_args in [
            ("stock", STOCK_ZEROFS, []),
            ("patched", PATCHED_ZEROFS, ["--cost-tuning"]),
        ]:
            # Use a fresh dataset directory per binary so rclone never sees an in-place directory swap
            ds_cur = f"ds-orphan-{label.replace('_', '-')}"
            vol_cur = os.path.join(s3dir, "bkt", "grail", "orphantest", ds_cur)
            meta_cur = os.path.join(s3dir, "bkt", "grail", "orphantest", "_grail_meta", ds_cur)
            shutil.copytree(snap_vol, vol_cur)

            # Advance ZeroFS internal segment epoch past the orphan's epoch (still blocking LIST segments/)
            proxy.block_seg_list = True
            env_adv = make_env(wd, f"adv-{label}", STOCK_ZEROFS, proxy.port)
            for _ in range(2):
                run_ctl(["promote", "--dataset", ds_cur, "--guard-mode", "rootless", "--profile", "mirror"], env_adv)
                run_ctl(["unmount", "--dataset", ds_cur], env_adv)

            # Inject the REAL sealed orphan segment(s) AND 1 malformed dummy segment
            for rel, data in orphan_bytes.items():
                dst = os.path.join(vol_cur, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                with open(dst, "wb") as f:
                    f.write(data)

            dummy_rel = "segments/00/0000000000000000/0000000000000000"
            dummy_dst = os.path.join(vol_cur, dummy_rel)
            os.makedirs(os.path.dirname(dummy_dst), exist_ok=True)
            with open(dummy_dst, "wb") as f:
                f.write(b"dummy-unverifiable-orphan")

            # Unblock LIST segments/ and mount with target binary -> orphan sweep runs immediately!
            proxy.block_seg_list = False
            proxy.reset()
            env_test = make_env(wd, f"test-{label}", zbin, proxy.port)
            ot = run_ctl(["promote", "--dataset", ds_cur, "--guard-mode", "rootless", "--profile", "mirror"] + extra_args, env_test)
            srv_log = os.path.join(env_test["GRAIL_REGISTRY_DIR"], "workspaces", ds_cur, "srv.log")

            # Wait up to 20s for orphan sweep completion line in srv.log
            t0 = time.monotonic()
            sweep_line = None
            while time.monotonic() - t0 < 20.0:
                if os.path.exists(srv_log):
                    txt = open(srv_log, errors="ignore").read()
                    for line in txt.splitlines():
                        if "orphan sweep: scanned" in line:
                            sweep_line = line
                            break
                if sweep_line:
                    break
                time.sleep(0.2)

            # Verify live.bin is intact
            got_live_sha = sha256_file(os.path.join(ot["mount_path"], "live.bin"))
            assert got_live_sha == live_sha, f"{label}: live.bin sha mismatch!"

            counts, seg_lists, deleted_paths = proxy.snap()
            remaining_segs = list_segment_relpaths(vol_cur)
            run_ctl(["unmount", "--dataset", ds_cur], env_test)

            deleted_orphans = [rel for rel in orphan_segs if rel not in remaining_segs]
            survived_live = [rel for rel in live_segs if rel in remaining_segs]
            dummy_survived = dummy_rel in remaining_segs
            s3_delete_hits = [p for p in deleted_paths if any(rel in p for rel in orphan_segs)]

            print(
                f"  [{label}] seg_lists={seg_lists} orphans_deleted={len(deleted_orphans)}/{len(orphan_segs)} "
                f"live_survived={len(survived_live)}/{len(live_segs)} dummy_kept={dummy_survived} "
                f"s3_deletes={len(s3_delete_hits)} sweep_log={sweep_line!r}"
            )

            assert sweep_line is not None, f"{label}: orphan sweep did not complete within 20s"
            assert len(deleted_orphans) == len(orphan_segs), f"{label}: expected all sealed orphans deleted, remaining={remaining_segs}"
            assert len(s3_delete_hits) == len(orphan_segs), f"{label}: expected S3 DELETE for each orphan, got {deleted_paths}"
            assert len(survived_live) == len(live_segs), f"{label}: live segments lost! {survived_live} vs {live_segs}"
            assert dummy_survived, f"{label}: expected corrupt dummy segment to be safely refused/kept"

            report["results"][label] = {
                "seg_list_calls": seg_lists,
                "orphans_deleted": deleted_orphans,
                "live_segments_survived": survived_live,
                "live_data_sha256_match": True,
                "dummy_malformed_segment_kept": dummy_survived,
                "s3_delete_paths": s3_delete_hits,
                "sweep_log_line": sweep_line,
            }

        out_p = os.path.join(WT, "experiments", "m8-orphan-deletion-report.json")
        with open(out_p, "w") as f:
            json.dump(report, f, indent=2)
        print(f"[PASS] M8_orphan_segment_deletion_verified -> {out_p}")
        return 0
    finally:
        proxy.stop()
        rc_proc.terminate()
        try:
            rc_proc.wait(timeout=5)
        except Exception:
            rc_proc.kill()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
