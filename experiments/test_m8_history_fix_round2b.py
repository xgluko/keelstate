#!/usr/bin/env python3
"""Round 2b regression tests for the Codex review of history-fix 058ada4. Offline mock S3."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import datetime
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
from test_m8_history_fix_round2 import content, make  # noqa: E402


def future(days=0, hours=0):
    return datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=days, hours=hours)


class Round2b(unittest.TestCase):
    def test_second_interrupt_during_reconciliation_keeps_committed(self):
        c, st, live = setup_two_gens()
        with open(pitr_lib.__file__) as fh:
            lines = fh.read().split("\n")
        hits = [i + 1 for i, l in enumerate(lines) if l.strip() == 'cas_state = "committed"' and i > 1300]
        target_line = hits[-1]  # assignment right after the confirming re-read
        code = getattr(pitr_lib.PitrStore, "_promote_locked", pitr_lib.PitrStore.restore).__code__
        fired = {"n": 0}

        def tracer(frame, event, arg):
            if frame.f_code is code and event == "line" and frame.f_lineno == target_line and not fired["n"]:
                fired["n"] = 1
                sys.settrace(None)
                raise KeyboardInterrupt()
            return tracer

        def ki():
            raise KeyboardInterrupt()

        hook_ring_put(c, after=ki)
        sys.settrace(tracer)
        try:
            with self.assertRaises(KeyboardInterrupt):
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        finally:
            sys.settrace(None)
        self.assertEqual(fired["n"], 1, "injection point not reached")
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 3)
        self.assertEqual(content(live), "OLD", "committed promotion rolled back by interrupt")

    def test_retried_412_after_entry_pruned_does_not_roll_back(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"n": 0}

        def retry(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h and state["n"] == 0:
                state["n"] = 1
                orig(method, key, body, query, extra_headers)  # landed: TXG 3
                src = _proc.mkdtemp()
                write(os.path.join(src, "a.txt"), "LATER\n")
                st.snapshot(src, expected_epoch=1)  # TXG 4
                st.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=3600, expected_epoch=1)
                return orig(method, key, body, query, extra_headers)  # retry -> 412
            return orig(method, key, body, query, extra_headers)

        c.request = retry
        try:
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        except pitr_lib.PitrError:
            pass
        finally:
            c.request = orig
        # Round 3: the client sends each PUT once, so this 412 is a confirmed non-commit of THIS
        # promote; the competing snapshot owns the head. Roll back to the pre-restore content.
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(leftovers(live), [])

    def test_empty_ring_with_positive_head_refused(self):
        c, st = make()
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "one\n")
        st.snapshot(src, expected_epoch=1)
        write(os.path.join(src, "a.txt"), "two\n")
        st.snapshot(src, expected_epoch=1)
        ring, _, _ = st.read_ring()
        ring["entries"] = []
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        c.request("PUT", st.ring_key(), pitr_lib.canonical_json_bytes(ring, omit_sha256=False))
        damaged = c.objects[st.ring_key()]["data"]
        write(os.path.join(src, "a.txt"), "three\n")
        with self.assertRaises(pitr_lib.PitrError):
            st.snapshot(src, expected_epoch=1)
        self.assertEqual(c.objects[st.ring_key()]["data"], damaged)

    def test_paused_writer_marker_not_expired(self):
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
                st.prune(grace_secs=3600, expected_epoch=1, now_override=future(hours=25))
            return res

        c.request = wrapped
        write(os.path.join(src, "a.txt"), "two\n")
        snap = st.snapshot(src, expected_epoch=1)
        c.request = orig
        self.assertIn(snap["uberblock"]["cas_root"]["pack_key"], c.objects)
        st.restore("latest", verify_only=True)

    def test_publish_between_pack_list_and_ring_read_not_deleted(self):
        c, st = make()
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "one\n")
        st.snapshot(src, expected_epoch=1)
        orig = c.request
        paused = {}

        def pause_cas(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith("ring.json") and not paused:
                paused.update(key=key, body=body, headers=extra_headers)
                return 500, None, b"paused"
            return orig(method, key, body, query, extra_headers)

        write(os.path.join(src, "a.txt"), "two\n")
        c.request = pause_cas
        try:
            st.snapshot(src, expected_epoch=1)
        except pitr_lib.PitrError:
            pass
        c.request = orig
        self.assertIn("body", paused)
        state = {"done": False}

        def wrapped(method, key="", body=b"", query=None, extra_headers=None):
            q = query or {}
            res = orig(method, key, body, query, extra_headers)
            if not state["done"] and method == "GET" and q.get("list-type") == "2" and "/pending/" in q.get("prefix", ""):
                state["done"] = True
                c.request = orig
                r = orig("PUT", paused["key"], paused["body"], None, paused["headers"])
                assert 200 <= r[0] < 300
                for m in [k for k in c.objects if "/pending/" in k]:
                    c.objects.pop(m)
                c.request = wrapped
            return res

        c.request = wrapped
        try:
            st.prune(grace_secs=3600, expected_epoch=1, now_override=future(hours=2))
        finally:
            c.request = orig
        self.assertTrue(state["done"], "hook did not fire")
        ring = st.read_ring()[0]
        head = [e for e in ring["entries"] if int(e["txg"]) == int(ring["head_txg"])][0]
        self.assertIn(head["cas_root"]["pack_key"], c.objects, "published head pack deleted")
        st.restore("latest", verify_only=True)

    def test_legacy_dataset_under_pending_not_deleted(self):
        c, a = make("d")
        sa = _proc.mkdtemp()
        write(os.path.join(sa, "a.txt"), "A\n")
        a.snapshot(sa, expected_epoch=1)
        nested = ["pfx/pitr/d/pending/sub/ring.json", "pfx/pitr/d/pending/sub/packs/gen-x/00000001-aaaa-bbbb.kpack"]
        for k in nested:
            c.request("PUT", k, b"nested")
        a.prune(grace_secs=0, expected_epoch=1, now_override=future(days=3))
        for k in nested:
            self.assertIn(k, c.objects, k)

    def test_nan_grace_rejected(self):
        c, st = make()
        for bad in (float("nan"), float("inf"), -1.0):
            with self.assertRaises(pitr_lib.PitrError):
                st.prune(grace_secs=bad, expected_epoch=1, unsafe_grace=True)

    def test_legacy_dataset_ids_without_slash_still_accepted(self):
        for ok in ("team+prod", "a b"):
            make(ok)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
