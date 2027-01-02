#!/usr/bin/env python3
"""Round 6 unit tests: shared-witness planned handover, group fencing, fenced takeover, profile interface."""
from __future__ import annotations

import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_LIB = Path(__file__).resolve().parents[1] / "lib"
if str(REPO_LIB) not in sys.path:
    sys.path.insert(0, str(REPO_LIB))

from backends.base import BackendConfigError, BackendEpochConflictError, BackendOpError
from backends.zfs import LocalZfsEpochAuthority, ZfsStorageBackend
from backends.zfs_lease import FileCasRecordStore, LeaseEpochAuthority, LeasePolicy
from backends.zfs_repl import ZfsReplicator
from backends.zfs_group import (
    LeaseSession, SharedWitnessPlannedHandover, WitnessLeaseOps, dataset_write_state,
    phase_of, unplanned_takeover_fenced,
)
from backends.zfs_profile import (
    ZfsProfileApplier, profile_from_props_candidates, profile_from_tuner_plan,
)
from test_zfs_backend_unit import FakeZfsRunner
from test_zfs_lease_unit import _fake_pipe_factory

POL = LeasePolicy(lease_ttl_secs=10.0, renew_interval_secs=3.0, safety_margin_secs=2.0,
                  takeover_margin_secs=2.0, observe_poll_secs=1.0)


def mk_storage(td, pool, runner, tag):
    return ZfsStorageBackend(pool=pool, parent_dataset="ks", mount_root=os.path.join(td, "m" + tag), runner=runner,
                             epoch_authority=LocalZfsEpochAuthority(os.path.join(td, "e" + tag)),
                             zfs_cfg={"encryption": {"enabled": False}})


class TestRound6(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        td = self.td.name
        self.ra, self.rb = FakeZfsRunner(pool="pa"), FakeZfsRunner(pool="pb")
        self.sa = mk_storage(td, "pa", self.ra, "a")
        self.sb = mk_storage(td, "pb", self.rb, "b")
        self.store = FileCasRecordStore(os.path.join(td, "cas"))
        self.auth = LeaseEpochAuthority(self.store, POL, lease_group="grp")
        self.lock_dir = os.path.join(td, "locks")
        for ds in ("d1", "d2"):
            self.sa.ensure_dataset(ds, master_key=None)

    def tearDown(self):
        self.td.cleanup()

    def session_a(self):
        rec, _, ls = self.auth.acquire_or_promote("grp", "A")
        s = LeaseSession(authority=self.auth, storage=self.sa, record=rec, lease=ls, lock_dir=self.lock_dir, datasets=["d1", "d2"])
        s.start()
        return s

    def ho(self):
        repl = ZfsReplicator(src_runner=self.ra, dst_runner=self.rb, pipe_fn=_fake_pipe_factory(self.ra, self.rb))
        return SharedWitnessPlannedHandover(
            intent_dir=os.path.join(self.td.name, "intent"), authority=self.auth, scope="grp",
            src_storage=self.sa, dst_storage=self.sb, src_host="A", dst_host="B", replicator=repl, lock_dir=self.lock_dir,
        )

    def rw(self, st, ds):
        ex, m, ro = dataset_write_state(st, ds)
        return m == "yes" and ro == "off"

    def test_group_membership_and_release_fences_all(self):
        s = self.session_a()
        rec, _ = self.store.get("grp")
        self.assertEqual(rec["datasets"], ["d1", "d2"])
        s.activate_rw("d1")
        s.activate_rw("d2")
        with self.assertRaises(BackendConfigError):
            s.activate_rw("d3")
        self.assertTrue(s.release())
        for ds in ("d1", "d2"):
            self.assertFalse(self.rw(self.sa, ds))
        rec, _ = self.store.get("grp")
        self.assertTrue(rec["released"])
        self.assertEqual(rec["datasets"], ["d1", "d2"])
        s.stop_watchdog()

    def test_shared_handover_moves_whole_group_and_blocks_stale_source_activation(self):
        s = self.session_a()
        s.activate_rw("d1")
        s.activate_rw("d2")
        h = self.ho()
        with self.assertRaises(BackendConfigError):
            h.datasets = ["d1"]
            h.start(transfer_id="partial")
        h.datasets = None
        res = h.start(transfer_id="t1")
        self.assertEqual(res["state"], "committed")
        for ds in ("d1", "d2"):
            self.assertFalse(self.rw(self.sa, ds), ds)
            self.assertTrue(self.rw(self.sb, ds), ds)
        rec, _ = self.store.get("grp")
        self.assertEqual(rec["owner"], "B")
        self.assertEqual(phase_of(rec), "active")
        self.assertEqual(rec["datasets"], ["d1", "d2"])
        # stale source session cannot re-activate
        with self.assertRaises(BackendEpochConflictError):
            s.activate_rw("d1")
        self.assertFalse(self.rw(self.sa, "d1"))
        s.stop_watchdog()

    def test_shared_handover_crash_recovery_every_step_and_concurrent_source_promote(self):
        for step in ("locked", "fenced", "snapshotted", "replicated", "transferred", "activated"):
            with self.subTest(step=step):
                self.tearDown()
                self.setUp()
                s = self.session_a()
                s.activate_rw("d1")
                s.activate_rw("d2")
                h = self.ho()
                with self.assertRaises(RuntimeError):
                    h.start(transfer_id="tc", crash_after=step)
                # concurrent stale promote on source while handover is in flight
                try:
                    s.activate_rw("d2")
                except BackendEpochConflictError:
                    pass
                res = h.resume("tc")
                self.assertEqual(res["state"], "committed")
                a_rw = [ds for ds in ("d1", "d2") if self.rw(self.sa, ds)]
                b_rw = [ds for ds in ("d1", "d2") if self.rw(self.sb, ds)]
                self.assertEqual(a_rw, [], f"source writable after handover at {step}")
                self.assertEqual(b_rw, ["d1", "d2"], f"destination not fully active at {step}")
                s.stop_watchdog()

    def test_fenced_takeover_requires_verified_fence(self):
        s = self.session_a()
        s.activate_rw("d1")
        s.activate_rw("d2")
        with self.assertRaises(BackendConfigError):
            unplanned_takeover_fenced(authority=self.auth, scope_hint="grp", host_id="B")

        calls = []

        class Hook:
            name = "kill-hook"
            ok = False
            def fence(self, host, scope, epoch):
                calls.append(host)
                return self.ok

        hook = Hook()
        auth_b = LeaseEpochAuthority(self.store, POL, lease_group="grp", fence_hook=hook)
        with self.assertRaises(BackendOpError):
            unplanned_takeover_fenced(authority=auth_b, scope_hint="grp", host_id="B")
        rec, _ = self.store.get("grp")
        self.assertEqual(phase_of(rec), "fencing")
        # nobody can activate while fencing
        with self.assertRaises(BackendEpochConflictError):
            s.activate_rw("d1")
        hook.ok = True
        # simulate hook killing A: fence A's datasets
        from backends.zfs_group import fence_datasets
        fence_datasets(self.sa, ["d1", "d2"])
        rec2, _, ls2 = unplanned_takeover_fenced(authority=auth_b, scope_hint="grp", host_id="B")
        self.assertEqual(phase_of(rec2), "active")
        self.assertEqual(rec2["owner"], "B")
        self.assertEqual(rec2["datasets"], ["d1", "d2"])
        s.stop_watchdog()

    def test_profile_interface(self):
        plan = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "arc_tuner_plan.json")))
        p = profile_from_tuner_plan(plan, dataset_class="sqlite")
        self.assertEqual(p.dataset_props["recordsize"], "16K")
        self.assertIn("zfs_arc_max", p.arc_runtime)
        self.assertIn("zfs_arc_evict_threads", p.arc_load_time)
        cands = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lib", "backends", "props_candidates.json")))
        lst = cands.get("pareto_candidates") or cands["previous_round2"]["pareto_candidates"]
        cid = next(x["id"] for x in lst if x.get("props", {}).get("compression") == "zstd-1")
        c = profile_from_props_candidates(cands, cid)
        self.assertEqual(c.dataset_props["compression"], "zstd-1")
        self.assertNotIn("ashift", c.dataset_props)  # creation-time prop never applied (v1 listed it, v2 does not)
        bad = {"pareto_candidates": [{"id": "x", "props": {"sync": "disabled"}}]}
        with self.assertRaises(BackendConfigError):
            profile_from_props_candidates(bad, "x")
        app = ZfsProfileApplier(self.ra, rollback_dir=self.td.name)
        dry = app.apply(["pa/ks/d1"], c)
        self.assertFalse(dry["executed"])
        ex = app.apply(["pa/ks/d1"], c, execute=True)
        self.assertTrue(ex["ok"], ex)
        self.assertEqual(self.sa.get_prop("pa/ks/d1", "compression"), "zstd-1")
        rb = app.rollback(ex["rollback_state_file"], execute=True)
        self.assertTrue(rb["executed"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
