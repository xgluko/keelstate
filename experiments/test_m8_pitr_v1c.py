#!/usr/bin/env python3
"""P1-1: an interrupted PITR handover must not block failover when PITR is off, and must be recoverable when PITR is on."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(ROOT, "lib"))
import pitr_lib  # noqa: E402
import s3_epoch  # noqa: E402

GRAILCTL = os.path.join(ROOT, "bin", "grailctl")
RCLONE = shutil.which("rclone") or "rclone"
AK, SK, MK = "pitrak", "pitrsk", "pitr-integration-master-key-01"


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class PendingHandover(unittest.TestCase):
    def setUp(self):
        self.td = _proc.mkdtemp(prefix="pitr-p11-")
        self.s3_dir = os.path.join(self.td, "s3")
        os.makedirs(os.path.join(self.s3_dir, "bucket"))
        self.port = free_port()
        self.proc = _proc.spawn(
            [RCLONE, "serve", "s3", self.s3_dir, "--addr", f"127.0.0.1:{self.port}", "--auth-key", f"{AK},{SK}", "--quiet"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.8)
        self.client = s3_epoch.S3Client(f"http://127.0.0.1:{self.port}", "bucket", AK, SK, region="us-east-1")

    def tearDown(self):
        subprocess.run(["pkill", "-f", self.td], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
        shutil.rmtree(self.td, ignore_errors=True)

    def host(self, host_id, pitr_enabled):
        h = os.path.join(self.td, host_id)
        reg, run, mnt = os.path.join(h, "reg"), os.path.join(h, "run"), os.path.join(h, "mnt")
        for d in (reg, run, mnt):
            os.makedirs(d, exist_ok=True)
        cfg = os.path.join(h, "cfg.json")
        ds = {"id": "ds1"}
        if pitr_enabled:
            ds["pitr_enabled"] = True
        with open(cfg, "w") as f:
            json.dump({
                "host_id": host_id,
                "r2": {"endpoint": f"http://127.0.0.1:{self.port}", "bucket": "bucket", "prefix": "p11", "region": "us-east-1", "allow_http": True},
                "guard_mode": "rootless",
                "registry_dir": reg,
                "runtime_dir": run,
                "mount_root": mnt,
                "zerofs_bin": os.path.join(ROOT, "bin", "zerofs"),
                "mem_gb": 0.125,
                "disk_gb": 0.25,
                "datasets": [ds],
            }, f)
        env = os.environ.copy()
        env["GRAIL_BUNDLE"] = f"{AK}:{SK}:{MK}"
        env["GRAIL_PP_RESOLVED"] = "1"
        env["KEELSTATE_HANDOVER_ABANDON_SECS"] = "0"
        return cfg, env

    def ctl(self, args, env, timeout=90):
        r = subprocess.run([GRAILCTL] + args, env=env, capture_output=True, text=True, timeout=timeout)
        try:
            payload = json.loads(r.stdout) if r.stdout.strip() else {}
        except Exception:
            payload = {"_raw": r.stdout}
        return r.returncode, payload, r.stderr

    def put_pending_ring(self):
        ring = {
            "schema_version": 1,
            "dataset": "ds1",
            "head_txg": 0,
            "head_epoch": 0,
            "writer_epoch": 0,
            "active_generation": None,
            "updated_at": "2026-12-31T00:00:00Z",
            "max_entries": 64,
            "entries": [],
            "handover_pending": True,
            "handover_id": "deadbeefdeadbeef",
            "handover_started_at": time.time() - 120,
        }
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        st, _, _ = self.client.request("PUT", "p11/pitr/ds1/ring.json", pitr_lib.canonical_json_bytes(ring, omit_sha256=False), extra_headers={"Content-Type": "application/json"})
        self.assertIn(st, (200, 201, 204))

    def ring(self):
        st, _, data = self.client.request("GET", "p11/pitr/ds1/ring.json")
        if st == 404:
            return None
        return json.loads(data.decode())

    def test_pitr_off_crash_mid_handover_does_not_block_next_handover_or_snapshot(self):
        cfg_a, env_a = self.host("host-a", False)
        rc, out, err = self.ctl(["promote", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--profile", "mirror", "--json"], env_a)
        self.assertEqual(rc, 0, err + str(out))
        rc, out, err = self.ctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--json"], env_a)
        self.assertEqual(rc, 0, err + str(out))
        self.put_pending_ring()
        cfg_b, env_b = self.host("host-b", False)
        rc, out, err = self.ctl(["promote", "--config", cfg_b, "--r2-config", cfg_b, "--dataset", "ds1", "--profile", "mirror", "--json"], env_b)
        self.assertEqual(rc, 0, f"next handover blocked: rc={rc} out={out} err={err}")
        src = os.path.join(self.td, "src")
        os.makedirs(src)
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("after-crash\n")
        rc, out, err = self.ctl(["history", "snapshot", "--config", cfg_b, "--r2-config", cfg_b, "--dataset", "ds1", "--source", src, "--json"], env_b)
        self.assertEqual(rc, 0, f"snapshot blocked: rc={rc} out={out} err={err}")
        self.ctl(["unmount", "--config", cfg_b, "--r2-config", cfg_b, "--dataset", "ds1", "--json"], env_b)

    def test_pitr_on_crash_then_reconcile_recovers_pending(self):
        cfg_a, env_a = self.host("host-a", True)
        rc, out, err = self.ctl(["promote", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--profile", "mirror", "--json"], env_a)
        self.assertEqual(rc, 0, err + str(out))
        # Simulate crash after the ring was frozen and before the fence.
        ring = self.ring() or {}
        ring["handover_pending"] = True
        ring["handover_id"] = "cafebabecafebabe"
        ring["handover_started_at"] = time.time() - 120
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        st, _, _ = self.client.request("PUT", "p11/pitr/ds1/ring.json", pitr_lib.canonical_json_bytes(ring, omit_sha256=False), extra_headers={"Content-Type": "application/json"})
        self.assertIn(st, (200, 201, 204))
        rc, out, err = self.ctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--json"], env_a)
        self.assertEqual(rc, 0, err + str(out))
        rc, out, err = self.ctl(["reconcile", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--autostart", "--json"], env_a)
        self.assertEqual(rc, 0, f"reconcile failed: rc={rc} out={out} err={err}")
        ring = self.ring()
        self.assertFalse(ring.get("handover_pending"), f"pending not recovered: {ring}")
        src = os.path.join(self.td, "src2")
        os.makedirs(src)
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("recovered\n")
        rc, out, err = self.ctl(["history", "snapshot", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--source", src, "--json"], env_a)
        self.assertEqual(rc, 0, f"snapshot after reconcile blocked: rc={rc} out={out} err={err}")
        self.ctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", "ds1", "--json"], env_a)



class MixedAndOrphan(unittest.TestCase):
    def _fixture(self):
        import importlib.util
        import tempfile
        sys.path.insert(0, HERE)
        from test_pitr_unit import MockS3Client
        from test_m8_pitr_v1b import ES
        old_path = os.path.join(_proc.mkdtemp(), "old_pitr.py")
        fixture = os.path.join(HERE, "fixtures", "pitr_lib_02c6f22.py")
        with open(fixture, "rb") as fx:
            blob = fx.read()
        with open(old_path, "wb") as fh:
            fh.write(blob)
        spec = importlib.util.spec_from_file_location("old_pitr_02", old_path)
        old = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(old)
        c = MockS3Client()
        es = ES()
        a = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "mk", "host-a", es)
        b = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "mk", "host-b", es)
        o = old.PitrStore(old.MeteredS3(c), "pfx", "ds1", "mk", "host-a", es)
        src = _proc.mkdtemp()
        return c, es, a, b, o, src

    def test_legacy_snapshot_during_handover_stays_in_history(self):
        import tempfile
        c, es, a, b, o, src = self._fixture()
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("one\n")
        a.snapshot(src, full=True)
        hid = b.prepare_ring_handover()["handover_id"]
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("two\n")
        o.snapshot(src, full=True)
        es.epoch = 2
        es.owner = "host-b"
        b.fence_ring_after_handover(owner_epoch=2, handover_id=hid)
        raw = json.loads(c.objects[b.ring_key()]["data"])
        entries = [int(e["txg"]) for e in raw["entries"]]
        self.assertIn(2, entries, f"legacy TXG 2 dropped: {entries}")

    def test_unfenced_owner_change_does_not_publish_orphan_pack(self):
        c, es, a, b, o, src = self._fixture()
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("one\n")
        o.snapshot(src, full=True)
        orig = c.request
        def hook(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith("ring.json"):
                return 503, None, b"unavailable"
            return orig(method, key, body, query, extra_headers)
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("NEVER-COMMITTED\n")
        c.request = hook
        try:
            try:
                o.snapshot(src, full=True)
            except Exception:
                pass
        finally:
            c.request = orig
        es.epoch = 2
        es.owner = "host-b"
        out = os.path.join(_proc.mkdtemp(), "o")
        b.restore("latest", to_dir=out)
        with open(os.path.join(out, "a.txt")) as f:
            self.assertEqual(f.read().strip(), "one")


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
