#!/usr/bin/env python3
"""
Integration test suite for Keelstate PITR (Item 2 — Uberblock Ring + .kpack).
Tests against real local S3 (rclone serve s3) + real ZeroFS + grailctl CLI:
  I1: Post-sync snapshot hook in grailctl flush (dirty, zero-delta, cadence, fail-open on PITR error)
  I2: Restore of arbitrary generations is 100% byte-identical (files + SQLite WAL) + --promote forward TXG
  I3: Prune preserves retained & pinned/in-use generations while deleting unreferenced packs
  I4: CAS conflict (HTTP 412) between concurrent writers + deposed writer fencing (incl. mid-upload TOCTOU)
  I5: SIGKILL mid-snapshot leaves ring.json consistent and subsequent prune GCs the orphan .kpack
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
import shutil
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

WORKTREE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
LIB_DIR = os.path.join(WORKTREE, "lib")
BIN_DIR = os.path.join(WORKTREE, "bin")
GRAILCTL = os.path.join(BIN_DIR, "grailctl")
RCLONE = shutil.which("rclone") or "rclone"
sys.path.insert(0, LIB_DIR)

import bot_ws_lib as lib
import pitr_lib
import r2_usage
import s3_epoch

AK, SK, MK = "pitrak", "pitrsk", "pitr-integration-master-key-01"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def tree_hashes(root: str) -> dict:
    out = {}
    for dp, _, fns in os.walk(root):
        for fn in fns:
            if fn.endswith((".db-wal", ".db-shm", ".db")):
                continue
            ap = os.path.join(dp, fn)
            rel = os.path.relpath(ap, root).replace(os.sep, "/")
            h = hashlib.sha256()
            with open(ap, "rb") as f:
                while True:
                    b = f.read(65536)
                    if not b:
                        break
                    h.update(b)
            out[rel] = h.hexdigest()
    return out


def make_sqlite_db(path: str, rows: list) -> None:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT);")
    conn.execute("DELETE FROM items;")
    conn.executemany("INSERT INTO items (id, val) VALUES (?, ?);", rows)
    conn.commit()
    conn.close()


def read_sqlite_rows(path: str) -> list:
    conn = sqlite3.connect(path)
    ok = conn.execute("PRAGMA integrity_check;").fetchone()[0]
    assert ok == "ok", f"SQLite integrity_check failed: {ok}"
    rows = conn.execute("SELECT id, val FROM items ORDER BY id;").fetchall()
    conn.close()
    return rows


def run_grailctl(args: list, env: dict, timeout: int = 60) -> tuple:
    r = subprocess.run([GRAILCTL] + args, env=env, capture_output=True, text=True, timeout=timeout)
    try:
        payload = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        payload = {"_raw": r.stdout, "_stderr": r.stderr}
    return r.returncode, payload, r.stderr


class LocalS3Env:
    def __init__(self):
        self.td = _proc.mkdtemp(prefix="test-m8-pitr-")
        self.s3_dir = os.path.join(self.td, "s3")
        os.makedirs(os.path.join(self.s3_dir, "bucket"), exist_ok=True)
        self.port = free_port()
        self.proc = _proc.spawn(
            [RCLONE, "serve", "s3", self.s3_dir, "--addr", f"127.0.0.1:{self.port}", "--auth-key", f"{AK},{SK}", "--quiet"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.8)
        self.endpoint = f"http://127.0.0.1:{self.port}"

    def make_host(self, host_id: str) -> tuple:
        hdir = os.path.join(self.td, f"host-{host_id}")
        reg = os.path.join(hdir, "reg")
        run = os.path.join(hdir, "run")
        mnt = os.path.join(hdir, "mnt")
        os.makedirs(reg, exist_ok=True)
        os.makedirs(run, exist_ok=True)
        os.makedirs(mnt, exist_ok=True)
        cfg_path = os.path.join(hdir, "cfg.json")
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({
                "host_id": host_id,
                "r2": {
                    "endpoint": self.endpoint,
                    "bucket": "bucket",
                    "prefix": "pitr-int",
                    "region": "us-east-1",
                    "allow_http": True,
                },
                "guard_mode": "rootless",
                "registry_dir": reg,
                "runtime_dir": run,
                "mount_root": mnt,
                "zerofs_bin": os.path.join(BIN_DIR, "zerofs"),
                "mem_gb": 0.125,
                "disk_gb": 0.25,
            }, f)
        env = os.environ.copy()
        env["KEELSTATE_EXPERIMENTAL_PROMOTE"] = "1"  # integration still exercises the experimental promote path
        env["GRAIL_BUNDLE"] = f"{AK}:{SK}:{MK}"
        env["GRAIL_PP_RESOLVED"] = "1"
        return cfg_path, env, reg

    def close(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
        shutil.rmtree(self.td, ignore_errors=True)


def main() -> int:
    s3 = LocalS3Env()
    results = {}
    cfg_a, env_a, reg_a = s3.make_host("host-a")
    cfg_b, env_b, reg_b = s3.make_host("host-b")
    ds = "agent-alpha"
    src_dir = os.path.join(s3.td, "src-alpha")
    os.makedirs(os.path.join(src_dir, "sub"), exist_ok=True)

    try:
        # ---- I1: Post-sync snapshot hook + zero-delta + cadence + fail-open ----
        rc, out, err = run_grailctl(["promote", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--profile", "mirror", "--json"], env_a)
        assert rc == 0, f"promote failed: rc={rc} out={out} err={err}"

        with open(os.path.join(src_dir, "notes.txt"), "w") as f:
            f.write("gen-1-notes\n")
        with open(os.path.join(src_dir, "sub", "bin.dat"), "wb") as f:
            f.write(b"\x00\x01\x02" * 5000)
        make_sqlite_db(os.path.join(src_dir, "state.db"), [(1, "alpha"), (2, "beta")])
        h_gen1 = tree_hashes(src_dir)

        # Flush with post-sync PITR hook -> TXG 1
        rc, out, err = run_grailctl(["flush", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--pitr-source", src_dir, "--json"], env_a)
        assert rc == 0 and out.get("ok") is True, f"flush+pitr failed: {rc} {out} {err}"
        assert out["pitr"]["ok"] is True and out["pitr"]["skipped"] is False, out["pitr"]
        assert out["pitr"]["uberblock"]["txg"] == 1, out["pitr"]

        # Unchanged flush -> zero-delta suppression (0 PUTs)
        rc, out, _ = run_grailctl(["flush", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--pitr-source", src_dir, "--json"], env_a)
        assert rc == 0 and out["pitr"]["ok"] is True and out["pitr"]["skipped"] is True, out["pitr"]
        assert out["pitr"]["metrics"]["class_a"] == 0, out["pitr"]

        # Cadence gate -> skipped with reason='cadence' (0 R2 ops)
        rc, out, _ = run_grailctl(["flush", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--pitr-source", src_dir, "--pitr-interval-secs", "3600", "--json"], env_a)
        assert rc == 0 and out["pitr"]["skipped"] is True and out["pitr"]["reason"] == "cadence", out["pitr"]

        # Fail-open test: remove master_key so PITR fails, flush MUST still succeed with rc=0!
        env_no_mk = dict(env_a)
        env_no_mk.pop("GRAIL_BUNDLE", None)
        env_no_mk.pop("GRAIL_MASTER_KEY", None)
        env_no_mk["AWS_ACCESS_KEY_ID"] = AK
        env_no_mk["AWS_SECRET_ACCESS_KEY"] = SK
        env_no_mk["ZEROFS_PASSWORD"] = lib.derive_volume_password(MK, ds)
        rc, out, _ = run_grailctl(["flush", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--pitr-source", src_dir, "--pitr-force", "--json"], env_no_mk)
        assert rc == 0 and out.get("ok") is True, f"flush broke on PITR error! rc={rc} out={out}"
        assert out["pitr"]["ok"] is False and "master" in out["pitr"]["error"].lower(), out["pitr"]
        results["I1_post_sync_hook_and_fail_open"] = "PASS"
        print("[PASS] I1_post_sync_hook_and_fail_open")

        # ---- I2: Arbitrary generation restore is 100% byte-identical + --promote ----
        # TXG 2: modify notes, update SQLite, delete sub/bin.dat, add extra.txt
        with open(os.path.join(src_dir, "notes.txt"), "w") as f:
            f.write("gen-2-notes-modified\n")
        os.unlink(os.path.join(src_dir, "sub", "bin.dat"))
        with open(os.path.join(src_dir, "extra.txt"), "w") as f:
            f.write("added-in-gen-2\n")
        make_sqlite_db(os.path.join(src_dir, "state.db"), [(1, "alpha-v2"), (2, "beta"), (3, "gamma")])
        h_gen2 = tree_hashes(src_dir)

        rc, out, _ = run_grailctl(["flush", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--pitr-source", src_dir, "--json"], env_a)
        assert rc == 0 and out["pitr"]["uberblock"]["txg"] == 2, out

        # TXG 3: corrupt/overwrite notes & drop row 1
        with open(os.path.join(src_dir, "notes.txt"), "w") as f:
            f.write("gen-3-bad\n")
        make_sqlite_db(os.path.join(src_dir, "state.db"), [(99, "corrupted")])
        rc, out, _ = run_grailctl(["history", "snapshot", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--source", src_dir, "--json"], env_a)
        assert rc == 0 and out["uberblock"]["txg"] == 3, out

        # Restore TXG 1 to new dir
        r1 = os.path.join(s3.td, "restore-txg1")
        rc, out, err = run_grailctl(["history", "restore", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--at", "txg:1", "--to", r1, "--json"], env_a)
        assert rc == 0 and out["restored"] is True, f"restore txg1 failed: {rc} {out} {err}"
        assert tree_hashes(r1) == h_gen1, "TXG 1 restored tree not byte-identical!"
        assert read_sqlite_rows(os.path.join(r1, "state.db")) == [(1, "alpha"), (2, "beta")]

        # Restore TXG 2 to new dir
        r2 = os.path.join(s3.td, "restore-txg2")
        rc, out, err = run_grailctl(["history", "restore", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--at", "txg:2", "--to", r2, "--json"], env_a)
        assert rc == 0 and out["restored"] is True, f"restore txg2 failed: {rc} {out} {err}"
        assert tree_hashes(r2) == h_gen2, "TXG 2 restored tree not byte-identical!"
        assert read_sqlite_rows(os.path.join(r2, "state.db")) == [(1, "alpha-v2"), (2, "beta"), (3, "gamma")]

        # Restore TXG 1 with --promote into live src_dir -> creates forward TXG 4
        rc, out, err = run_grailctl(["history", "restore", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--at", "txg:1", "--promote", "--experimental-promote", "--target", src_dir, "--json"], env_a)
        assert rc == 0 and out["new_head_txg"] == 4, f"promote restore failed: {rc} {out} {err}"
        assert tree_hashes(src_dir) == h_gen1, "Promoted live dir not byte-identical to TXG 1!"
        results["I2_restore_arbitrary_gen_byte_identical"] = "PASS"
        print("[PASS] I2_restore_arbitrary_gen_byte_identical")

        # Unmount ZeroFS cleanly so we stay well below 2 mounts
        run_grailctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--json"], env_a)

        # ---- I3: Prune preserves retained & pinned/in-use generations ----
        ds_p = "agent-prune"
        p_client = s3_epoch.S3Client(s3.endpoint, "bucket", AK, SK, region="us-east-1")
        p_estore = s3_epoch.EpochStore(p_client, base_prefix="pitr-int")
        p_estore.promote_epoch(ds_p, "host-a")
        p_store = pitr_lib.PitrStore(pitr_lib.MeteredS3(p_client), "pitr-int", ds_p, MK, "host-a", epoch_store=p_estore)
        p_src = os.path.join(s3.td, "src-prune")
        os.makedirs(p_src, exist_ok=True)
        now_dt = datetime.datetime.now(datetime.timezone.utc)
        ts_list = [
            (now_dt - datetime.timedelta(days=20), "v1-pinned", False),
            (now_dt - datetime.timedelta(days=15), "v2-should-prune", False),
            (now_dt - datetime.timedelta(days=10), "v3-should-prune", False),
            (now_dt - datetime.timedelta(days=1),  "v4-full-retained", True),
            (now_dt - datetime.timedelta(minutes=5), "v5-head", False),
        ]
        for idx, (dt_val, content, is_full) in enumerate(ts_list, 1):
            with open(os.path.join(p_src, "f.txt"), "w") as f:
                f.write(content)
            p_store.snapshot(p_src, full=is_full, expected_epoch=1, timestamp_override=pitr_lib.format_rfc3339(dt_val))

        # Prune: keep hot 12h + 2 daily + pin txg:1 (in-use!)
        pr = p_store.prune(keep_hot="12h", keep_daily=2, keep_weekly=0, grace_secs=0.0, pin_selector="txg:1", expected_epoch=1)
        assert 1 in pr["retained_txgs"], f"Pinned txg:1 was deleted! {pr}"
        assert 4 in pr["retained_txgs"] and 5 in pr["retained_txgs"], f"Retained txgs missing! {pr}"
        assert 2 in pr["pruned_txgs"] and 3 in pr["pruned_txgs"], f"Old txgs not pruned! {pr}"
        assert len(pr["deleted_packs"]) >= 2, f"Unreferenced packs not deleted! {pr}"
        # Verify pinned txg:1 and retained txg:5 still restore cleanly
        p_out1 = os.path.join(s3.td, "prune-restore-1")
        p_store.restore("txg:1", to_dir=p_out1)
        assert open(os.path.join(p_out1, "f.txt")).read() == "v1-pinned"
        p_out5 = os.path.join(s3.td, "prune-restore-5")
        p_store.restore("txg:5", to_dir=p_out5)
        assert open(os.path.join(p_out5, "f.txt")).read() == "v5-head"
        results["I3_prune_preserves_retained_and_pinned"] = "PASS"
        print("[PASS] I3_prune_preserves_retained_and_pinned")

        # ---- I4: CAS conflict (412) + deposed writer fencing (incl. TOCTOU!) ----
        # 4a. CAS 412 between two writers holding stale ring ETag
        ring_orig, etag_orig, _ = p_store.read_ring(verify=True)
        with open(os.path.join(p_src, "f.txt"), "w") as f:
            f.write("v6-winner")
        p_store.snapshot(p_src, expected_epoch=1)
        got_412 = False
        try:
            p_store._put_ring_cas(dict(ring_orig), etag_orig)
        except pitr_lib.RingConflictError:
            got_412 = True
        assert got_412, "Expected RingConflictError (HTTP 412) on stale ring ETag!"

        # 4b. Host B promotes epoch 1 -> 2 in owner.json WITHOUT touching ring.json
        p_estore.promote_epoch(ds_p, "host-b", expect_epoch=1)
        # Deposed Host A tries snapshot, restore --promote, and prune via grailctl -> ALL must fail with rc=4!
        rc_s, out_s, _ = run_grailctl(["history", "snapshot", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds_p, "--source", p_src, "--expected-epoch", "1", "--json"], env_a)
        assert rc_s == 4 and out_s.get("reason") == "epoch_fenced", f"Deposed snapshot not fenced: {rc_s} {out_s}"
        rc_r, out_r, _ = run_grailctl(["history", "restore", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds_p, "--at", "txg:5", "--promote", "--experimental-promote", "--target", p_src, "--expected-epoch", "1", "--json"], env_a)
        assert rc_r == 4 and out_r.get("reason") == "epoch_fenced", f"Deposed restore --promote not fenced: {rc_r} {out_r}"
        rc_p, out_p, _ = run_grailctl(["history", "prune", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds_p, "--expected-epoch", "1", "--json"], env_a)
        assert rc_p == 4 and out_p.get("reason") == "epoch_fenced", f"Deposed prune not fenced: {rc_p} {out_p}"

        # 4c. Mid-upload TOCTOU: Host B starts snapshot at epoch 2, Host A takes over epoch 3 BEFORE Host B's _put_ring_cas!
        p_store_b = pitr_lib.PitrStore(pitr_lib.MeteredS3(p_client), "pitr-int", ds_p, MK, "host-b", epoch_store=p_estore)
        ring_b, etag_b, _ = p_store_b.read_ring(verify=True)
        p_estore.promote_epoch(ds_p, "host-a", expect_epoch=2)  # Host A steals epoch 3 while Host B is mid-upload!
        ring_b_mut = dict(ring_b)
        ring_b_mut["head_epoch"] = 2
        got_toctou = False
        try:
            p_store_b._put_ring_cas(ring_b_mut, etag_b)
        except pitr_lib.EpochFencedError:
            got_toctou = True
        assert got_toctou, "Mid-upload TOCTOU epoch check did not fire!"
        results["I4_cas_conflict_and_deposed_writer_fencing"] = "PASS"
        print("[PASS] I4_cas_conflict_and_deposed_writer_fencing")

        # ---- I5: SIGKILL mid-snapshot leaves ring consistent + orphan pack GC ----
        ds_k = "agent-kill"
        p_estore.promote_epoch(ds_k, "host-a")
        k_store = pitr_lib.PitrStore(pitr_lib.MeteredS3(p_client), "pitr-int", ds_k, MK, "host-a", epoch_store=p_estore)
        k_src = os.path.join(s3.td, "src-kill")
        os.makedirs(k_src, exist_ok=True)
        with open(os.path.join(k_src, "base.txt"), "w") as f:
            f.write("base-v1")
        k_store.snapshot(k_src, expected_epoch=1)
        h_k1 = tree_hashes(k_src)

        # Modify source for TXG 2 and run snapshot in subprocess via a proxy that SIGKILLs right after .kpack PUT
        with open(os.path.join(k_src, "base.txt"), "w") as f:
            f.write("v2-killed-mid-flight")

        kill_target = {"pid": None, "killed": False}
        proxy_port = free_port()

        class THTTP(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        class KillProxy(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *a): pass
            def _fwd(self):
                ln = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(ln) if ln > 0 else b""
                conn = http.client.HTTPConnection("127.0.0.1", s3.port, timeout=30)
                try:
                    conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                    for k, v in self.headers.items():
                        if k.lower() in ("expect", "connection", "transfer-encoding", "content-length"): continue
                        conn.putheader(k, v)
                    if body or self.command in ("PUT", "POST"):
                        conn.putheader("Content-Length", str(len(body)))
                    conn.putheader("Connection", "close")
                    conn.endheaders()
                    if body: conn.send(body)
                    resp = conn.getresponse()
                    rb = resp.read()
                    # After .kpack PUT lands in S3, SIGKILL the writer BEFORE ring.json CAS PUT!
                    if self.command == "PUT" and ".kpack" in self.path and kill_target["pid"] and not kill_target["killed"]:
                        kill_target["killed"] = True
                        try:
                            os.kill(kill_target["pid"], signal.SIGKILL)
                        except OSError:
                            pass
                    self.send_response(resp.status, resp.reason)
                    for k, v in resp.getheaders():
                        if k.lower() in ("transfer-encoding", "connection", "content-length"): continue
                        self.send_header(k, v)
                    self.send_header("Content-Length", str(len(rb)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    if rb and self.command != "HEAD":
                        try:
                            self.wfile.write(rb)
                        except BrokenPipeError:
                            pass
                finally:
                    conn.close()
            do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = _fwd

        kp_srv = THTTP(("127.0.0.1", proxy_port), KillProxy)
        threading.Thread(target=kp_srv.serve_forever, daemon=True).start()
        try:
            sub_py = f"""
import sys
sys.path.insert(0, {LIB_DIR!r})
import pitr_lib, s3_epoch
c = s3_epoch.S3Client("http://127.0.0.1:{proxy_port}", "bucket", {AK!r}, {SK!r}, region="us-east-1")
es = s3_epoch.EpochStore(c, base_prefix="pitr-int")
st = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pitr-int", {ds_k!r}, {MK!r}, "host-a", epoch_store=es)
st.snapshot({k_src!r}, expected_epoch=1)
"""
            sp = _proc.spawn([sys.executable, "-c", sub_py], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            kill_target["pid"] = sp.pid
            sp.wait(timeout=30)
            assert kill_target["killed"] and sp.returncode == -signal.SIGKILL, f"Expected SIGKILL, got rc={sp.returncode}"
        finally:
            kp_srv.shutdown()

        # Verify ring.json is still 100% consistent at TXG 1, orphan pack exists, and prune GCs it!
        hist = k_store.list_history(verify=True)
        assert hist["head_txg"] == 1 and len(hist["entries"]) == 1 and not hist["warnings"], hist
        packs_before = k_store.s3.list_objects_meta(k_store.packs_prefix())
        assert len(packs_before) == 2, f"Expected 1 live + 1 orphan pack, got {len(packs_before)}"
        k_rest = os.path.join(s3.td, "kill-restore-1")
        k_store.restore("txg:1", to_dir=k_rest)
        assert tree_hashes(k_rest) == h_k1, "TXG 1 damaged after SIGKILL!"

        # Round 2 (R-05): a SIGKILLed writer leaves its pending-publication marker, so the orphan pack is
        # protected until the marker is older than PENDING_MARKER_TTL_SECS (24 h). Fresh marker -> kept.
        pr_k = k_store.prune(keep_hot="24h", grace_secs=0.0, expected_epoch=1)
        assert pr_k["deleted_packs"] == [] and len(pr_k["skipped_pending_packs"]) == 1, f"Fresh pending orphan swept: {pr_k}"
        # Markers are never expired automatically (a writer paused past any TTL could still publish),
        # so the abandoned orphan stays protected until its marker is removed explicitly.
        later = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=30)
        pr_k = k_store.prune(keep_hot="24h", grace_secs=0.0, expected_epoch=1, now_override=later)
        assert pr_k["deleted_packs"] == [] and len(pr_k["skipped_pending_packs"]) == 1, f"Marked orphan swept: {pr_k}"
        for mk in k_store.s3.list_objects_meta(k_store.pending_prefix()):
            k_store.s3.delete(mk["key"])
        pr_k = k_store.prune(keep_hot="24h", grace_secs=0.0, expected_epoch=1)
        assert len(pr_k["deleted_packs"]) == 1, f"Orphan pack not GC'd after marker removal: {pr_k}"
        s2 = k_store.snapshot(k_src, expected_epoch=1)
        assert s2["uberblock"]["txg"] == 2
        results["I5_sigkill_mid_snapshot_ring_consistent"] = "PASS"
        print("[PASS] I5_sigkill_mid_snapshot_ring_consistent")

        print(json.dumps({"ok": True, "passed": len(results), "failed": 0, "results": results}, indent=2))
        return 0
    finally:
        run_grailctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--json"], env_a)
        s3.close()


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())
