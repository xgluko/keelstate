#!/usr/bin/env python3
"""Round 3c: SIGTERM during restore --promote before the ring CAS rolls the target back."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import os
import signal
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_m8_history_fix_review import setup_two_gens, leftovers  # noqa: E402
from test_m8_history_fix_round2 import content  # noqa: E402


class Round3c(unittest.TestCase):
    def test_sigterm_before_ring_cas_rolls_back(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"done": False}

        def hook(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith(".kpack") and not state["done"]:
                state["done"] = True
                os.kill(os.getpid(), signal.SIGTERM)
            return orig(method, key, body, query, extra_headers)

        c.request = hook
        try:
            with self.assertRaises(BaseException) as cm:
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        finally:
            c.request = orig
        self.assertNotIsInstance(cm.exception, unittest.SkipTest)
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 2)
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(leftovers(live), [])
        self.assertIs(signal.getsignal(signal.SIGTERM), _proc._on_signal)
        self.assertEqual(_proc.previous_signal_handler(signal.SIGTERM), signal.SIG_DFL)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
