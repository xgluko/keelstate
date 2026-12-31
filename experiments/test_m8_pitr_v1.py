#!/usr/bin/env python3
"""PITR v1 scope: in-place promote disabled by default; R-04 deposed snapshot/prune cannot commit or delete."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(ROOT, "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_pitr_unit import MockS3Client  # noqa: E402
from test_m8_history_fix_review import write  # noqa: E402

MSG = "in-place promote disabled in v1; restore into a new path and swap manually after unmount"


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
    src = _proc.mkdtemp()
    write(os.path.join(src, "a.txt"), "OLD\n")
    a.snapshot(src, expected_epoch=1)
    write(os.path.join(src, "a.txt"), "CURRENT\n")
    a.snapshot(src, expected_epoch=1)
    return c, es, a, src


def handover_on_ring_put(c, es):
    orig = c.request
    state = {"done": False}

    def delayed(method, key="", body=b"", query=None, extra_headers=None):
        h = {k.lower(): v for k, v in (extra_headers or {}).items()}
        if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
            state["done"] = True
            es.epoch = 2
            es.owner = "host-b"
            c.request = orig
            b = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-b", es)
            b.fence_ring_after_handover()
            c.request = delayed
        return orig(method, key, body, query, extra_headers)

    c.request = delayed
    return orig


class V1(unittest.TestCase):
    def _run(self, argv, env_extra=None):
        env = os.environ.copy()
        env.pop("KEELSTATE_EXPERIMENTAL_PROMOTE", None)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(argv, env=env, capture_output=True, text=True, timeout=30)

    def test_default_promote_refused_keelstate_history(self):
        r = self._run([sys.executable, os.path.join(ROOT, "bin", "keelstate-history"), "restore", "ds1", "--at", "txg:1", "--promote", "--target", "/tmp/none"])
        self.assertEqual(r.returncode, 2)
        self.assertIn(MSG, r.stderr)

    def test_experimental_flag_without_env_still_refused(self):
        r = self._run([sys.executable, os.path.join(ROOT, "bin", "keelstate-history"), "restore", "ds1", "--at", "txg:1", "--promote", "--experimental-promote", "--target", "/tmp/none"])
        self.assertEqual(r.returncode, 2)
        self.assertIn(MSG, r.stderr)

    def test_default_promote_refused_grailctl(self):
        r = self._run([sys.executable, os.path.join(ROOT, "bin", "grailctl"), "history", "restore", "--dataset", "ds1", "--at", "txg:1", "--promote", "--target", "/tmp/none", "--json"])
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn(MSG, r.stdout + r.stderr)

    def test_deposed_snapshot_does_not_commit(self):
        c, es, a, src = setup()
        write(os.path.join(src, "a.txt"), "STALE-A\n")
        orig = handover_on_ring_put(c, es)
        try:
            with self.assertRaises((pitr_lib.EpochFencedError, pitr_lib.RingConflictError)):
                a.snapshot(src, expected_epoch=1, force=True)
        finally:
            c.request = orig
        ring = a.read_ring()[0]
        self.assertEqual(int(ring["head_txg"]), 2)
        self.assertEqual([int(e["txg"]) for e in ring["entries"]], [1, 2])

    def test_deposed_prune_does_not_unlink_or_delete(self):
        c, es, a, src = setup()
        packs_before = sorted(o["key"] for o in a.s3.list_objects_meta(a.packs_prefix()))
        orig = handover_on_ring_put(c, es)
        try:
            with self.assertRaises((pitr_lib.EpochFencedError, pitr_lib.RingConflictError)):
                a.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=0, unsafe_grace=True, expected_epoch=1)
        finally:
            c.request = orig
        ring = a.read_ring()[0]
        self.assertEqual([int(e["txg"]) for e in ring["entries"]], [1, 2])
        packs_after = sorted(o["key"] for o in a.s3.list_objects_meta(a.packs_prefix()))
        self.assertEqual(packs_before, packs_after)

    def test_deposed_first_snapshot_cannot_create_ring_after_handover_fence(self):
        c = MockS3Client()
        es = ES()
        a = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)
        b = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-b", es)
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "A1\n")
        orig = c.request
        state = {"done": False}

        def hook(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-none-match" in h and not state["done"]:
                state["done"] = True
                es.epoch = 2
                es.owner = "host-b"
                c.request = orig
                b.fence_ring_after_handover()
                c.request = hook
            return orig(method, key, body, query, extra_headers)

        c.request = hook
        try:
            with self.assertRaises((pitr_lib.EpochFencedError, pitr_lib.RingConflictError)):
                a.snapshot(src, expected_epoch=1)
        finally:
            c.request = orig
        srcb = _proc.mkdtemp()
        write(os.path.join(srcb, "a.txt"), "B2\n")
        b.snapshot(srcb, expected_epoch=2, force=True)
        ring = b.read_ring()[0]
        self.assertIsNotNone(ring)
        self.assertEqual([int(e["epoch"]) for e in ring["entries"]], [2])




class PruneOrder(unittest.TestCase):
    def test_unreadable_retained_manifest_does_not_unlink_restorable_txg(self):
        import datetime
        c = MockS3Client()
        es = ES()
        st = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "GOOD-OLD\\n")
        st.snapshot(src, expected_epoch=1, full=True)
        write(os.path.join(src, "a.txt"), "NEWER\\n")
        st.snapshot(src, expected_epoch=1, full=True)
        ring = st.read_ring()[0]
        head = [e for e in ring["entries"] if int(e["txg"]) == int(ring["head_txg"])][0]
        pk = head["cas_root"]["pack_key"]
        orig = c.request

        def bad(method, key="", body=b"", query=None, extra_headers=None):
            if method == "GET" and key == pk:
                return 404, None, b""
            return orig(method, key, body, query, extra_headers)

        c.request = bad
        future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=3)
        try:
            with self.assertRaises(pitr_lib.GCAbortError):
                st.prune(keep_hot="24h", keep_daily=14, keep_weekly=4, grace_secs=3600, expected_epoch=1, now_override=future)
        finally:
            c.request = orig
        ring = st.read_ring()[0]
        self.assertEqual([int(e["txg"]) for e in ring["entries"]], [1, 2])


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
