#!/usr/bin/env python3
"""Round 8 regression tests: release/reacquire data-loss path (formal REPORT) and gated helper."""
from __future__ import annotations

import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import os
import sys
import tempfile
import unittest
from pathlib import Path

LIB = Path(__file__).resolve().parents[1] / "lib"
sys.path.insert(0, str(LIB))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_zfs_backend_unit import FakeZfsRunner  # noqa: E402
from backends.base import BackendEpochConflictError  # noqa: E402
from backends.zfs import ZfsStorageBackend  # noqa: E402
from backends.zfs_lease import FileCasRecordStore, LeaseEpochAuthority  # noqa: E402


class TestReleaseReacquire(unittest.TestCase):
    def setUp(self) -> None:
        self.td = tempfile.TemporaryDirectory()
        self.auth = LeaseEpochAuthority(FileCasRecordStore(self.td.name), lease_group="grp")

    def tearDown(self) -> None:
        self.td.cleanup()

    def rec(self):
        return self.auth.store.get("grp")[0]

    def test_other_host_cannot_acquire_after_release(self) -> None:
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        self.assertTrue(rec.get("bootstrap"))
        self.assertTrue(self.auth._release_after_session_fence("grp", "A", rec["epoch"], ls.lease_id))
        self.assertEqual(self.rec()["released_by"], "A")
        with self.assertRaises(BackendEpochConflictError):
            self.auth.acquire_or_promote("grp", "B")
        rec2, _, _ = self.auth.acquire_or_promote("grp", "A")
        self.assertEqual(rec2["owner"], "A")
        self.assertTrue(rec2.get("bootstrap"))

    def test_bootstrap_lost_after_other_owner(self) -> None:
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        # Simulate a planned handover A -> B recorded on the witness.
        cur, etag = self.auth.store.get("grp")
        upd = dict(cur, owner="B", prev_owner="A", bootstrap=False)
        self.auth.store.put_if_match("grp", upd, etag)
        cur, etag = self.auth.store.get("grp")
        self.auth.store.put_if_match("grp", dict(cur, released=True, released_by="B"), etag)
        recb, _, _ = self.auth.acquire_or_promote("grp", "B")
        self.assertFalse(recb.get("bootstrap"))
        # B releases and reacquires: prev_owner == B, but bootstrap must stay false.
        self.assertTrue(self.auth._release_after_session_fence("grp", "B", recb["epoch"], recb["lease_id"]))
        recb2, _, _ = self.auth.acquire_or_promote("grp", "B")
        self.assertEqual(recb2["prev_owner"], "B")
        self.assertFalse(recb2.get("bootstrap"))

    def test_provenance_bootstrap_requires_flag(self) -> None:
        src = (LIB / "backends" / "zfs_gate_helper.py").read_text()
        self.assertIn('rec.get("bootstrap") is True', src)
        self.assertNotIn('prev in (None, "", req["host"])', src)


if __name__ == "__main__":
    unittest.main()
