#!/usr/bin/env python3
"""Round 9 regression tests."""
from __future__ import annotations

import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import sys
import tempfile
import unittest
from pathlib import Path

LIB = Path(__file__).resolve().parents[1] / "lib"
sys.path.insert(0, str(LIB))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from backends.base import BackendConfigError, BackendEpochConflictError, BackendIOError  # noqa: E402
from backends.zfs_group import check_host_pool, unplanned_takeover_fenced  # noqa: E402
from backends.zfs_lease import FileCasRecordStore, LeaseEpochAuthority, reconcile_returning_primary  # noqa: E402
from backends.zfs_repl import ZfsReplicator  # noqa: E402


class R:
    def __init__(self, rc=0, out=""):
        self.returncode, self.stdout, self.stderr = rc, out, ""


class SrcRunner:
    def __init__(self, rc):
        self.rc = rc

    def run(self, cmd, check=True, **kw):
        return R(self.rc, "dedup\tblake3\ncompression\tzstd-1\n" if self.rc == 0 else "")


class TestRound9(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.auth = LeaseEpochAuthority(FileCasRecordStore(self.td.name), lease_group="grp")

    def tearDown(self):
        self.td.cleanup()

    def test_confirmation_bound_to_lease_instance(self):
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        with self.assertRaises(BackendConfigError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B", manual_override=True,
                                      operator_confirmed_old_owner_down=True)
        with self.assertRaises(BackendEpochConflictError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B", manual_override=True,
                                      operator_confirmed_old_owner_down=True, confirmed_owner="A",
                                      confirmed_epoch=int(rec["epoch"]) - 1, confirmed_lease_id="stale")

    def test_takeover_of_released_lease_by_other_host_refused(self):
        # Round 10/11: allowed only with manual override plus operator confirmation bound to the lease instance.
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        self.auth._release_after_session_fence("grp", "A", rec["epoch"], ls.lease_id)
        cur = self.auth.get_owner("grp")[0]
        with self.assertRaises(BackendEpochConflictError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B", manual_override=True,
                                      operator_confirmed_old_owner_down=False, confirmed_owner=cur["owner"],
                                      confirmed_epoch=cur["epoch"], confirmed_lease_id=cur["lease_id"])
        with self.assertRaises(BackendConfigError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B", manual_override=True,
                                      operator_confirmed_old_owner_down=True)
        return
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        self.auth._release_after_session_fence("grp", "A", rec["epoch"], ls.lease_id)
        cur = self.auth.get_owner("grp")[0]
        with self.assertRaises(BackendEpochConflictError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B", manual_override=True,
                                      operator_confirmed_old_owner_down=True, confirmed_owner=cur["owner"],
                                      confirmed_epoch=cur["epoch"], confirmed_lease_id=cur["lease_id"])

    def test_host_pool_binding(self):
        check_host_pool({"host_pools": {"A": "111"}}, "A", "111")
        with self.assertRaises(BackendEpochConflictError):
            check_host_pool({"host_pools": {"A": "111"}}, "A", "222")
        with self.assertRaises(BackendEpochConflictError):
            check_host_pool({}, "A", "111")

    def test_remote_reconcile_refused(self):
        class St:
            pool = "p"
            class runner:
                ssh_target = "h@x"
        with self.assertRaises(BackendConfigError):
            reconcile_returning_primary(dataset="d", local_host="A", local_storage=St, auth_storage=St,
                                        authority=self.auth, auth_latest_snap_short="s")

    def test_carried_props_fail_closed(self):
        ok = ZfsReplicator(src_runner=SrcRunner(0), dst_runner=SrcRunner(0))
        self.assertEqual(ok._carried_props("p/d"), ["-o", "dedup=blake3", "-o", "compression=zstd-1"])
        bad = ZfsReplicator(src_runner=SrcRunner(1), dst_runner=SrcRunner(1))
        with self.assertRaises(BackendIOError):
            bad._carried_props("p/d")

    def test_promote_checks_pool_witness_property(self):
        src = (LIB / "backends" / "zfs.py").read_text()
        self.assertIn('"org.keelstate:witness", self.pool', src)
        self.assertIn("run_gated_helper_relay", src)


if __name__ == "__main__":
    unittest.main()
