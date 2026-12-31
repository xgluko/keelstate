#!/usr/bin/env python3
"""Round 2 regression tests for history-fix 02ffcbd (Codex review R-01, R-02, R-05, R-06, R-07).
Offline, in-memory S3 mock."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import datetime
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_pitr_unit import MockS3Client, MockEpochStore  # noqa: E402
from test_m8_history_fix_review import setup_two_gens, hook_ring_put, read, write, leftovers  # noqa: E402


def content(live):
    p = os.path.join(live, "a.txt")
    return read(p).strip() if os.path.exists(p) else "<missing>"


def make(dataset="ds1"):
    c = MockS3Client()
    es = MockEpochStore(1, "host-a")
    return c, pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", dataset, "master-key-for-test", "host-a", es)


class Round2(unittest.TestCase):
    def test_r01_keyboard_interrupt_after_committed_cas_keeps_promoted(self):
        c, st, live = setup_two_gens()

        def interrupt():
            raise KeyboardInterrupt()

        hook_ring_put(c, after=interrupt)
        with self.assertRaises(KeyboardInterrupt):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        ring = st.read_ring()[0]
        self.assertEqual(int(ring["head_txg"]), 3)
        self.assertEqual(content(live), "OLD")
        self.assertEqual(leftovers(live), [])

    def test_r01b_interrupt_before_cas_still_rolls_back(self):
        c, st, live = setup_two_gens()
        orig = c.request

        def wrapped(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith(".kpack"):
                raise KeyboardInterrupt()
            return orig(method, key, body, query, extra_headers)

        c.request = wrapped
        with self.assertRaises(KeyboardInterrupt):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        c.request = orig
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 2)
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(leftovers(live), [])

    def test_r02_retried_cas_412_after_landed_keeps_promoted(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"n": 0}

        def retry(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h and state["n"] == 0:
                state["n"] = 1
                orig(method, key, body, query, extra_headers)
                return orig(method, key, body, query, extra_headers)
            return orig(method, key, body, query, extra_headers)

        c.request = retry
        res = st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(res["new_head_txg"], 3)
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 3)
        self.assertEqual(content(live), "OLD")
        self.assertEqual(leftovers(live), [])

    def test_r02b_real_412_conflict_still_rolls_back(self):
        c, st, live = setup_two_gens()
        hook_ring_put(c, before=lambda: (412, None, b""))
        with self.assertRaises(pitr_lib.RingConflictError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 2)
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")

    def _corrupt_drop_txg1(self, c, st):
        ring, _, _ = st.read_ring()
        ring["entries"] = [e for e in ring["entries"] if int(e["txg"]) != 1]
        body = pitr_lib.canonical_json_bytes(ring, omit_sha256=False)
        c.request("PUT", st.ring_key(), body, extra_headers={"Content-Type": "application/json"})
        return c.objects[st.ring_key()]["data"]

    def test_r06_snapshot_and_promote_fail_closed_on_corrupt_ring(self):
        c, st = make()
        src = _proc.mkdtemp()
        for name, val in (("a.txt", "one\n"), ("a.txt", "two\n"), ("b.txt", "three\n")):
            write(os.path.join(src, name), val)
            st.snapshot(src, expected_epoch=1)
        damaged = self._corrupt_drop_txg1(c, st)
        packs_before = sorted(k for k in c.objects if k.endswith(".kpack"))
        write(os.path.join(src, "c.txt"), "four\n")
        with self.assertRaises(pitr_lib.PitrError):
            st.snapshot(src, expected_epoch=1)
        self.assertEqual(c.objects[st.ring_key()]["data"], damaged, "snapshot rewrote the corrupt ring")
        live = _proc.mkdtemp()
        with self.assertRaises(pitr_lib.PitrError):
            st.restore("txg:2", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(c.objects[st.ring_key()]["data"], damaged, "promote rewrote the corrupt ring")
        with self.assertRaises(pitr_lib.GCAbortError):
            st.prune(grace_secs=0, expected_epoch=1)
        self.assertEqual(sorted(k for k in c.objects if k.endswith(".kpack")), packs_before)

    def test_r05_prune_grace0_between_pack_put_and_cas_keeps_pack(self):
        c, st = make()
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "one\n")
        st.snapshot(src, expected_epoch=1)
        orig = c.request
        state = {"done": False}

        def wrapped(method, key="", body=b"", query=None, extra_headers=None):
            res = orig(method, key, body, query, extra_headers)
            if method == "PUT" and key.endswith(".kpack") and not state["done"]:
                state["done"] = True
                st.prune(grace_secs=0, expected_epoch=1)
            return res

        c.request = wrapped
        write(os.path.join(src, "a.txt"), "two\n")
        snap = st.snapshot(src, expected_epoch=1)
        c.request = orig
        pk = snap["uberblock"]["cas_root"]["pack_key"]
        self.assertIn(pk, c.objects)
        out = os.path.join(_proc.mkdtemp(), "o")
        st.restore("latest", to_dir=out)
        self.assertEqual(read(os.path.join(out, "a.txt")), "two\n")

    def test_r05b_cli_grace_below_minimum_rejected_without_unsafe(self):
        c, st = make()
        rejected = False
        try:
            st.prune(grace_secs=0, expected_epoch=1, unsafe_grace=False)
        except TypeError:
            rejected = False  # no such guard
        except pitr_lib.PitrError:
            rejected = True
        self.assertTrue(rejected, "grace below 600 s accepted without unsafe_grace")
        if hasattr(pitr_lib, "MIN_PRUNE_GRACE_SECS"):
            st.prune(grace_secs=0, expected_epoch=1, unsafe_grace=True)

    def test_r07_nested_dataset_id_rejected_and_foreign_keys_kept(self):
        with self.assertRaises(pitr_lib.PitrError):
            make("d/packs/sub")
        c, a = make("d")
        sa = _proc.mkdtemp()
        write(os.path.join(sa, "a.txt"), "A\n")
        a.snapshot(sa, expected_epoch=1)
        nested = [
            "pfx/pitr/d/packs/sub/ring.json",
            "pfx/pitr/d/packs/sub/packs/gen-20261231-0001/00000001-88049259-d654af24.kpack",
        ]
        for k in nested:
            c.request("PUT", k, b"nested")
        future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=2)
        a.prune(grace_secs=0, expected_epoch=1, now_override=future)
        for k in nested:
            self.assertIn(k, c.objects, k)


if __name__ == "__main__":
    with _proc.session():
        unittest.main()
