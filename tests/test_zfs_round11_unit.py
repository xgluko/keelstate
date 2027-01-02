#!/usr/bin/env python3
"""Round 11 regression tests."""
from __future__ import annotations

import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import sys
import unittest
from pathlib import Path

LIB = Path(__file__).resolve().parents[1] / "lib"
sys.path.insert(0, str(LIB))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_zfs_backend_unit import FakeZfsRunner  # noqa: E402
from backends.zfs import ZfsStorageBackend, ZfsPitrBackend, LocalZfsEpochAuthority  # noqa: E402
import tempfile, os  # noqa: E402


class TestRestoreCrashWindow(unittest.TestCase):
    def test_interrupted_restore_is_rolled_back_not_recreated_empty(self):
        td = tempfile.TemporaryDirectory()
        r = FakeZfsRunner(pool="pa")
        ep = LocalZfsEpochAuthority(os.path.join(td.name, "ep"))
        st = ZfsStorageBackend(pool="pa", parent_dataset="ks", mount_root=td.name + "/m", runner=r,
                               epoch_authority=ep, zfs_cfg={"encryption": {"enabled": False}})
        ep.promote_epoch("d1", "A")
        st.promote_mount("d1", "A", 1, "p1", None)
        p = ZfsPitrBackend(runner=r, storage=st, epoch_authority=ep, dataset="d1", host_id="A")
        snap = p.snapshot(expected_epoch=1)

        def stop(cmd):
            if cmd[:2] == ["zfs", "set"] and "-prerestore-" in cmd[-1]:
                raise SystemExit
        r.fail_hook = stop
        try:
            p.restore(snap["short_name"], promote=True, expected_epoch=1)
        except SystemExit:
            pass
        r.fail_hook = None
        self.assertNotIn("pa/ks/d1", r.datasets)
        pre = [n for n in r.datasets if n.startswith("pa/ks/d1-prerestore-")]
        self.assertEqual(len(pre), 1)
        snaps_before = [n for n in r.snapshots if n.startswith(pre[0] + "@")]
        self.assertTrue(snaps_before)
        st.promote_mount("d1", "A", 1, "p1", None)
        self.assertIn("pa/ks/d1", r.datasets)
        self.assertFalse([n for n in r.datasets if n.startswith("pa/ks/d1-prerestore-")])
        self.assertTrue([n for n in r.snapshots if n.startswith("pa/ks/d1@")], "history must survive recovery")
        td.cleanup()


if __name__ == "__main__":
    unittest.main()
