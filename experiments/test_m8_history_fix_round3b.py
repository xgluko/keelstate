#!/usr/bin/env python3
"""Round 3b regression tests (final review of f13124f). Offline mock S3."""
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
from test_m8_history_fix_review import setup_two_gens, write, read, leftovers  # noqa: E402
from test_m8_history_fix_round2 import content  # noqa: E402


class Round3b(unittest.TestCase):
    def test_snapshot_of_live_during_promote_keeps_committed_content(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"done": False}

        def snap_live(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith(".kpack") and not state["done"]:
                state["done"] = True
                c.request = orig
                st.snapshot(live, expected_epoch=1, force=True)
                c.request = snap_live
            return orig(method, key, body, query, extra_headers)

        c.request = snap_live
        try:
            try:
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
            except pitr_lib.RingConflictError:
                pass
        finally:
            c.request = orig
        out = os.path.join(_proc.mkdtemp(), "o")
        st.restore("latest", to_dir=out)
        self.assertEqual(content(live), content(out), "live diverged from committed head")
        self.assertEqual(content(live), "OLD")

    def test_interrupt_during_swap_restores_target(self):
        c, st, live = setup_two_gens()
        real = os.rename

        def rename(a, b):
            r = real(a, b)
            if os.path.abspath(a) == live and ".pre-restore." in b:
                raise KeyboardInterrupt()
            return r

        os.rename = rename
        try:
            with self.assertRaises(KeyboardInterrupt):
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        finally:
            os.rename = real
        self.assertTrue(os.path.isdir(live), "live directory missing after interrupt during swap")
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 2)

    def test_promote_lock_location_independent_of_tmpdir(self):
        src = open(pitr_lib.__file__).read()
        self.assertIn('os.path.join("/var/tmp", "keelstate-promote-locks")', src)
        self.assertNotIn('tempfile.gettempdir(), "keelstate-promote-locks"', src)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
