#!/usr/bin/env python3
"""Round 3 regression tests (review of ad67ed2): competing writer 412, concurrent promotions, pre-dispatch interrupt."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import os
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(ROOT, "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_m8_history_fix_review import setup_two_gens, write, read, leftovers  # noqa: E402
from test_m8_history_fix_round2 import content  # noqa: E402


class Round3(unittest.TestCase):
    def test_competing_snapshot_412_rolls_back_promote(self):
        c, st, live = setup_two_gens()
        orig = c.request
        state = {"done": False}

        def competing(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith(".kpack") and not state["done"]:
                state["done"] = True
                c.request = orig
                src = _proc.mkdtemp()
                write(os.path.join(src, "a.txt"), "SNAPSHOT-C\n")
                st.snapshot(src, expected_epoch=1, force=True)
                c.request = competing
            return orig(method, key, body, query, extra_headers)

        c.request = competing
        try:
            with self.assertRaises(pitr_lib.RingConflictError):
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        finally:
            c.request = orig
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 3)
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(leftovers(live), [])

    def test_sigint_during_final_lease_read_rolls_back(self):
        c, st, live = setup_two_gens()
        es = st.epoch_store
        orig_owner = es.get_owner
        orig = c.request
        state = {"armed": False}

        def owner(ds):
            if state["armed"]:
                state["armed"] = False
                raise KeyboardInterrupt()
            return orig_owner(ds)

        def arm(method, key="", body=b"", query=None, extra_headers=None):
            res = orig(method, key, body, query, extra_headers)
            if method == "PUT" and key.endswith(".kpack"):
                state["armed"] = True
            return res

        c.request = arm
        es.get_owner = owner
        try:
            with self.assertRaises(KeyboardInterrupt):
                st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        finally:
            c.request = orig
            es.get_owner = orig_owner
        self.assertEqual(int(st.read_ring()[0]["head_txg"]), 2)
        self.assertEqual(content(live), "LIVE-UNSYNCED-WORK")
        self.assertEqual(leftovers(live), [])

    def test_concurrent_promotions_same_target_serialized(self):
        c, st, live = setup_two_gens()
        parent = os.path.dirname(live)
        gate = os.path.join(parent, "gate")
        paused = os.path.join(parent, "paused")
        script = textwrap.dedent(f'''
            import os, sys, time, pickle
            sys.path[:0] = [{os.path.join(ROOT, "lib")!r}, {HERE!r}]
            import pitr_lib
            role, path = sys.argv[1], sys.argv[2]
            blob = pickle.load(open(path, "rb"))
            c = blob["client"]
            es = blob["epoch"]
            st = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)
            live = {live!r}
            if role == "A":
                orig = c.request
                def hook(method, key="", body=b"", query=None, extra_headers=None):
                    if method == "PUT" and key.endswith(".kpack") and not os.path.exists({paused!r}):
                        open({paused!r}, "w").close()
                        while not os.path.exists({gate!r}):
                            time.sleep(0.05)
                    return orig(method, key, body, query, extra_headers)
                c.request = hook
                sel = "txg:1"
            else:
                sel = "txg:2"
            try:
                r = st.restore(sel, promote=True, target_dir=live, expected_epoch=1)
                print(role, "ok", r["new_head_txg"])
            except BaseException as e:
                print(role, "raised", type(e).__name__)
            pickle.dump(c, open(path + "." + role, "wb"))
        ''')
        import pickle
        blob_path = os.path.join(parent, "mock.pkl")
        with open(blob_path, "wb") as fh:
            pickle.dump({"client": c, "epoch": st.epoch_store}, fh)
        sp = os.path.join(parent, "child.py")
        write(sp, script)
        a = _proc.spawn([sys.executable, sp, "A", blob_path], stdout=subprocess.PIPE, text=True)
        for _ in range(200):
            if os.path.exists(paused):
                break
            time.sleep(0.05)
        self.assertTrue(os.path.exists(paused), "A did not pause")
        b = _proc.spawn([sys.executable, sp, "B", blob_path], stdout=subprocess.PIPE, text=True)
        time.sleep(1.5)
        b_finished_while_a_paused = b.poll() is not None
        open(gate, "w").close()
        out_a = a.communicate(timeout=60)[0].strip()
        out_b = b.communicate(timeout=60)[0].strip()
        # B's writes went to its own copy of the mock; reload both and compare via files is not possible,
        # so check local state only plus each process result.
        print(out_a, "|", out_b)
        self.assertIn("A ok", out_a)
        self.assertIn("B ok", out_b)
        self.assertFalse(b_finished_while_a_paused, "B promoted while A held the target")
        # Serialized: B waited for A, then promoted on top. Final live equals B's restored TXG 2.
        self.assertEqual(content(live), "NEWER")
        self.assertEqual(leftovers(live), [])


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
