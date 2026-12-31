#!/usr/bin/env python3
"""Regression tests for the independent review of history-fix a7e5174 (restore --promote failure paths).
Offline, in-memory S3 mock."""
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
import s3_epoch  # noqa: E402
from test_pitr_unit import MockS3Client, MockEpochStore  # noqa: E402


def make():
    c = MockS3Client()
    es = MockEpochStore(1, "host-a")
    return c, es, pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)


def read(p):
    with open(p) as f:
        return f.read()


def write(p, s):
    with open(p, "w") as f:
        f.write(s)


def leftovers(live):
    base = os.path.basename(live)
    return sorted(d for d in os.listdir(os.path.dirname(live)) if d.startswith(base + "."))


def setup_two_gens():
    c, es, st = make()
    src = _proc.mkdtemp()
    write(os.path.join(src, "a.txt"), "OLD\n")
    st.snapshot(src, expected_epoch=1)
    write(os.path.join(src, "a.txt"), "NEWER\n")
    st.snapshot(src, expected_epoch=1)
    live = os.path.join(_proc.mkdtemp(), "live")
    os.makedirs(live)
    write(os.path.join(live, "a.txt"), "LIVE-UNSYNCED-WORK\n")
    return c, st, live


def hook_ring_put(c, before=None, after=None):
    orig = c.request
    state = {"done": False}

    def wrapped(method, key="", body=b"", query=None, extra_headers=None):
        h = {k.lower(): v for k, v in (extra_headers or {}).items()}
        is_ring_cas = method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]
        if is_ring_cas and before is not None:
            state["done"] = True
            return before()
        res = orig(method, key, body, query, extra_headers)
        if is_ring_cas and after is not None:
            state["done"] = True
            after()
        return res

    c.request = wrapped


def hook_pack_put(c, action):
    orig = c.request
    state = {"done": False}

    def wrapped(method, key="", body=b"", query=None, extra_headers=None):
        if method == "PUT" and key.endswith(".kpack") and not state["done"]:
            state["done"] = True
            return action()
        return orig(method, key, body, query, extra_headers)

    c.request = wrapped


class TestPromoteOutcome(unittest.TestCase):
    def test_r01_cas_landed_but_response_lost_keeps_promoted_target(self):
        c, st, live = setup_two_gens()

        def lost():
            raise s3_epoch.S3RemoteTimeoutError("simulated timeout after commit")

        hook_ring_put(c, after=lost)
        res = st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertTrue(res["restored"])
        self.assertEqual(res["new_head_txg"], 3)
        self.assertEqual(read(os.path.join(live, "a.txt")), "OLD\n")
        ring, _, _ = st.read_ring()
        self.assertEqual(int(ring["head_txg"]), 3)
        self.assertEqual(leftovers(live), [])
        self.assertTrue(any("lost" in w for w in res["warnings"]), res["warnings"])

    def test_r02_cas_timeout_not_landed_preserves_both(self):
        c, st, live = setup_two_gens()

        def timeout():
            raise s3_epoch.S3RemoteTimeoutError("simulated timeout before commit")

        hook_ring_put(c, before=timeout)
        with self.assertRaises(pitr_lib.PromoteOutcomeUnknownError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        # Ambiguous transport error with the entry absent: keep both copies, never destroy local work.
        self.assertEqual(read(os.path.join(live, "a.txt")), "OLD\n")
        lo = leftovers(live)
        self.assertEqual(len(lo), 1, lo)
        self.assertEqual(read(os.path.join(os.path.dirname(live), lo[0], "a.txt")), "LIVE-UNSYNCED-WORK\n")
        ring, _, _ = st.read_ring()
        self.assertEqual(int(ring["head_txg"]), 2)

    def test_r03_cas_timeout_and_reread_fails_preserves_both(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"armed": False}

        def wrapped(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h:
                orig(method, key, body, query, extra_headers)
                state["armed"] = True
                raise s3_epoch.S3RemoteTimeoutError("lost")
            if method == "GET" and key.endswith("ring.json") and state["armed"]:
                raise s3_epoch.S3RemoteTimeoutError("reread failed")
            return orig(method, key, body, query, extra_headers)

        c.request = wrapped
        with self.assertRaises(pitr_lib.PromoteOutcomeUnknownError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(read(os.path.join(live, "a.txt")), "OLD\n")
        lo = leftovers(live)
        self.assertEqual(len(lo), 1, lo)
        self.assertEqual(read(os.path.join(os.path.dirname(live), lo[0], "a.txt")), "LIVE-UNSYNCED-WORK\n")

    def test_r04_forward_pack_put_failure_rolls_back_target(self):
        c, st, live = setup_two_gens()
        hook_pack_put(c, lambda: (500, None, b"boom"))
        with self.assertRaises(pitr_lib.PitrError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(read(os.path.join(live, "a.txt")), "LIVE-UNSYNCED-WORK\n")
        self.assertEqual(leftovers(live), [])
        ring, _, _ = st.read_ring()
        self.assertEqual(int(ring["head_txg"]), 2)

    def test_r05_forward_pack_put_timeout_rolls_back_target(self):
        c, st, live = setup_two_gens()

        def timeout():
            raise s3_epoch.S3RemoteTimeoutError("pack put timeout")

        hook_pack_put(c, timeout)
        with self.assertRaises(s3_epoch.S3RemoteTimeoutError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(read(os.path.join(live, "a.txt")), "LIVE-UNSYNCED-WORK\n")
        self.assertEqual(leftovers(live), [])

    def test_r06_definitive_cas_5xx_is_unknown_not_rollback(self):
        c, st, live = setup_two_gens()
        hook_ring_put(c, before=lambda: (503, None, b"unavailable"))
        with self.assertRaises(pitr_lib.PromoteOutcomeUnknownError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        lo = leftovers(live)
        self.assertEqual(len(lo), 1, lo)

    def test_r07_cas_403_rolls_back(self):
        c, st, live = setup_two_gens()
        hook_ring_put(c, before=lambda: (403, None, b"denied"))
        with self.assertRaises(pitr_lib.PitrError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        self.assertEqual(read(os.path.join(live, "a.txt")), "LIVE-UNSYNCED-WORK\n")
        self.assertEqual(leftovers(live), [])


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
