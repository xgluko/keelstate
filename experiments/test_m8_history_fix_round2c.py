#!/usr/bin/env python3
"""Round 2c regression tests for the Codex review of history-fix e81ceb8. Offline mock S3."""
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
from test_m8_history_fix_review import setup_two_gens, read, write, leftovers  # noqa: E402
from test_m8_history_fix_round2 import content, make  # noqa: E402


def later(hours=2):
    return datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=hours)


def pause_snapshot_before_cas(c, st, src):
    orig = c.request
    paused = {}

    def pause(method, key="", body=b"", query=None, extra_headers=None):
        if method == "PUT" and key.endswith("ring.json") and not paused:
            paused.update(key=key, body=body, headers=extra_headers)
            return 500, None, b"paused"
        return orig(method, key, body, query, extra_headers)

    c.request = pause
    try:
        st.snapshot(src, expected_epoch=1)
    except pitr_lib.PitrError:
        pass
    c.request = orig
    return paused


class Round2c(unittest.TestCase):
    def test_malformed_pending_marker_aborts_prune(self):
        c, st = make()
        src = _proc.mkdtemp()
        write(os.path.join(src, "a.txt"), "one\n")
        st.snapshot(src, expected_epoch=1)
        write(os.path.join(src, "a.txt"), "two\n")
        paused = pause_snapshot_before_cas(c, st, src)
        self.assertIn("body", paused)
        markers = [k for k in c.objects if "/pending/" in k]
        self.assertTrue(markers)
        for k in markers:
            c.objects[k]["data"] = b'{"pack_key": null}'
        packs_before = sorted(k for k in c.objects if k.endswith(".kpack"))
        with self.assertRaises(pitr_lib.GCAbortError):
            st.prune(grace_secs=3600, expected_epoch=1, now_override=later())
        self.assertEqual(sorted(k for k in c.objects if k.endswith(".kpack")), packs_before)

    def test_prune_rejects_head_beyond_entries(self):
        c, st = make()
        src = _proc.mkdtemp()
        for v in ("1", "2", "3"):
            write(os.path.join(src, "a.txt"), v)
            st.snapshot(src, expected_epoch=1)
        ring, _, _ = st.read_ring()
        ring["head_txg"] = 4
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        c.request("PUT", st.ring_key(), pitr_lib.canonical_json_bytes(ring, omit_sha256=False))
        packs_before = sorted(k for k in c.objects if k.endswith(".kpack"))
        with self.assertRaises(pitr_lib.GCAbortError):
            st.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=0, expected_epoch=1)
        self.assertEqual(sorted(k for k in c.objects if k.endswith(".kpack")), packs_before)

    def test_prune_rejects_ring_emptied_between_reads(self):
        c, st = make()
        src = _proc.mkdtemp()
        for v in ("1", "2", "3"):
            write(os.path.join(src, "a.txt"), v)
            st.snapshot(src, expected_epoch=1)
        orig = c.request
        state = {"n": 0}

        def empty_between(method, key="", body=b"", query=None, extra_headers=None):
            res = orig(method, key, body, query, extra_headers)
            if method == "GET" and key.endswith("ring.json") and not (query or {}):
                state["n"] += 1
                if state["n"] == 1:
                    ring = json.loads(res[2])
                    ring["entries"] = []
                    ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
                    orig("PUT", key, body=pitr_lib.canonical_json_bytes(ring, omit_sha256=False))
            return res

        c.request = empty_between
        packs_before = sorted(k for k in c.objects if k.endswith(".kpack"))
        try:
            with self.assertRaises(pitr_lib.GCAbortError):
                st.prune(grace_secs=0, expected_epoch=1)
        finally:
            c.request = orig
        self.assertEqual(sorted(k for k in c.objects if k.endswith(".kpack")), packs_before)

    def test_cas_429_with_entry_absent_is_unknown_not_rollback(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"done": False}

        def reject(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
                state["done"] = True
                return 429, None, b"slow down"
            return orig(method, key, body, query, extra_headers)

        c.request = reject
        err = None
        try:
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        except pitr_lib.PitrError as e:
            err = e
        finally:
            c.request = orig
        self.assertIsInstance(err, pitr_lib.PromoteOutcomeUnknownError)
        self.assertEqual(content(live), "OLD")
        self.assertEqual(len(leftovers(live)), 1)
        self.assertEqual(read(os.path.join(os.path.dirname(live), leftovers(live)[0], "a.txt")), "LIVE-UNSYNCED-WORK\n")


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
