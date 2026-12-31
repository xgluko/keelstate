#!/usr/bin/env python3
"""R-04 window: a deposed owner's ring PUT lands after the epoch advance and before the fence."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_pitr_unit import MockS3Client  # noqa: E402
from test_m8_history_fix_review import write  # noqa: E402


class ES:
    def __init__(self):
        self.epoch = 1
        self.owner = "host-a"

    def get_owner(self, ds):
        return {"epoch": self.epoch, "owner": self.owner}, "e"


def setup():
    c = MockS3Client()
    es = ES()
    a = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)
    b = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-b", es)
    src = _proc.mkdtemp()
    write(os.path.join(src, "a.txt"), "ONE\n")
    a.snapshot(src, expected_epoch=1, full=True)
    write(os.path.join(src, "a.txt"), "TWO\n")
    a.snapshot(src, expected_epoch=1, full=True)
    return c, es, a, b, src


def stale_put_lands_before_fence(c, es, b, after_land=None):
    orig = c.request
    state = {"done": False}

    def hook(method, key="", body=b"", query=None, extra_headers=None):
        h = {k.lower(): v for k, v in (extra_headers or {}).items()}
        if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
            state["done"] = True
            if hasattr(b, "prepare_ring_handover"):
                b.prepare_ring_handover()
            es.epoch = 2
            es.owner = "host-b"
            res = orig(method, key, body, query, extra_headers)
            c.request = orig
            b.fence_ring_after_handover()
            if after_land:
                after_land()
            c.request = hook
            return res
        return orig(method, key, body, query, extra_headers)

    c.request = hook
    return orig


class R04Window(unittest.TestCase):
    def test_stale_prune_before_fence_does_not_lose_txg1(self):
        c, es, a, b, src = setup()
        orig = stale_put_lands_before_fence(c, es, b)
        try:
            try:
                a.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=3600, expected_epoch=1)
            except (pitr_lib.EpochFencedError, pitr_lib.RingConflictError, pitr_lib.PitrError):
                pass
        finally:
            c.request = orig
        entries = [int(e["txg"]) for e in b.read_ring()[0]["entries"]]
        self.assertIn(1, entries, f"TXG 1 lost from ring: {entries}")
        out = os.path.join(_proc.mkdtemp(), "o")
        b.restore("txg:1", to_dir=out)
        with open(os.path.join(out, "a.txt")) as f:
            self.assertEqual(f.read().strip(), "ONE")

    def test_stale_snapshot_before_fence_does_not_become_latest(self):
        c, es, a, b, src = setup()
        write(os.path.join(src, "a.txt"), "STALE-A\n")
        orig = stale_put_lands_before_fence(c, es, b)
        try:
            try:
                a.snapshot(src, expected_epoch=1, force=True)
            except (pitr_lib.EpochFencedError, pitr_lib.RingConflictError, pitr_lib.PitrError):
                pass
        finally:
            c.request = orig
        out = os.path.join(_proc.mkdtemp(), "o")
        b.restore("latest", to_dir=out)
        with open(os.path.join(out, "a.txt")) as f:
            self.assertEqual(f.read().strip(), "TWO")

    def test_stale_prune_after_fence_does_not_lose_txg1(self):
        c, es, a, b, src = setup()
        orig = c.request
        state = {"done": False}

        def hook(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
                state["done"] = True
                if hasattr(b, "prepare_ring_handover"):
                    b.prepare_ring_handover()
                es.epoch = 2
                es.owner = "host-b"
                c.request = orig
                b.fence_ring_after_handover()
                res = orig(method, key, body, query, extra_headers)
                return res
            return orig(method, key, body, query, extra_headers)

        c.request = hook
        try:
            try:
                a.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=3600, expected_epoch=1)
            except (pitr_lib.EpochFencedError, pitr_lib.RingConflictError, pitr_lib.PitrError):
                pass
        finally:
            c.request = orig
        entries = [int(e["txg"]) for e in b.read_ring()[0]["entries"]]
        self.assertIn(1, entries, f"TXG 1 lost from ring: {entries}")
        out = os.path.join(_proc.mkdtemp(), "o")
        b.restore("txg:1", to_dir=out)
        with open(os.path.join(out, "a.txt")) as f:
            self.assertEqual(f.read().strip(), "ONE")


class CliGuards(unittest.TestCase):
    def test_keelstate_history_refuses_unmounted_mountpoint(self):
        import json, subprocess
        td = _proc.mkdtemp()
        reg = os.path.join(td, "reg")
        mnt = os.path.join(td, "mnt")
        os.makedirs(os.path.join(reg, "workspaces", "ds1"))
        os.makedirs(mnt)
        with open(os.path.join(reg, "workspaces", "ds1", "state.json"), "w") as f:
            json.dump({"mnt": mnt}, f)
        env = os.environ.copy()
        env["GRAIL_BUNDLE"] = "ak:sk:master-key-for-test"
        env["GRAIL_REGISTRY_DIR"] = reg
        cli = os.path.join(HERE, "..", "bin", "keelstate-history")
        r = subprocess.run(
            [sys.executable, cli, "snapshot", "ds1", "--source", mnt, "--endpoint", "http://127.0.0.1:9", "--bucket", "b", "--registry-dir", reg, "--no-epoch-check"],
            env=env, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(r.returncode, 2, r.stderr + r.stdout)
        self.assertIn("not mounted", r.stderr)

    def test_promote_rc6_when_fence_fails(self):
        import json, socket, subprocess, shutil, time
        td = _proc.mkdtemp(prefix="rc6-")
        s3dir = os.path.join(td, "s3")
        os.makedirs(os.path.join(s3dir, "bucket"))
        sock = socket.socket(); sock.bind(("127.0.0.1", 0)); port = sock.getsockname()[1]; sock.close()
        proc = _proc.spawn([shutil.which("rclone") or "rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{port}", "--auth-key", "pitrak,pitrsk", "--quiet"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(0.8)
        reg = os.path.join(td, "reg"); run = os.path.join(td, "run"); mnt = os.path.join(td, "mnt")
        for d in (reg, run, mnt):
            os.makedirs(d)
        cfg = os.path.join(td, "cfg.json")
        root = os.path.abspath(os.path.join(HERE, ".."))
        json.dump({"host_id": "host-b", "r2": {"endpoint": f"http://127.0.0.1:{port}", "bucket": "bucket", "prefix": "rc6", "region": "us-east-1", "allow_http": True}, "guard_mode": "rootless", "registry_dir": reg, "runtime_dir": run, "mount_root": mnt, "zerofs_bin": os.path.join(root, "bin", "zerofs"), "mem_gb": 0.125, "disk_gb": 0.25, "datasets": [{"id": "dsrc6", "pitr_enabled": True}]}, open(cfg, "w"))
        env = os.environ.copy()
        env["GRAIL_BUNDLE"] = "pitrak:pitrsk:pitr-integration-master-key-01"
        env["GRAIL_PP_RESOLVED"] = "1"
        wrapper = os.path.join(td, "promote_fence_fail.py")
        open(wrapper, "w").write(
            "import sys, runpy\n"
            "sys.path.insert(0, %r)\n"
            "import pitr_lib\n"
            "def boom(self):\n"
            "    raise pitr_lib.PitrError('injected fence failure')\n"
            "pitr_lib.PitrStore.fence_ring_after_handover = boom\n"
            "sys.argv = [%r, 'promote', '--config', %r, '--r2-config', %r, '--dataset', 'dsrc6', '--profile', 'mirror', '--json']\n"
            "runpy.run_path(%r, run_name='__main__')\n"
            % (os.path.join(root, "lib"), os.path.join(root, "bin", "grailctl"), cfg, cfg, os.path.join(root, "bin", "grailctl"))
        )
        try:
            r = subprocess.run([sys.executable, wrapper], env=env, capture_output=True, text=True, timeout=90)
            self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
            self.assertIn("pitr_ring_fence_failed", r.stdout + r.stderr)
        finally:
            subprocess.run(["pkill", "-f", td], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
            shutil.rmtree(td, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
