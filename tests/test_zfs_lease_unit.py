#!/usr/bin/env python3
"""Unit tests for consolidated Phase 3: wall-clock-free monotonic observation, per-group leasing,
R2 Class A cost math, external fencing hooks (default OFF), watchdog, quarantine, daemon, SSH ControlMaster, and CLI."""
from __future__ import annotations

import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
from local_s3_cas_server import LocalS3CasServer  # noqa: E402,F401
import hashlib
import http.server
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Dict, Tuple

REPO_LIB = Path(__file__).resolve().parents[1] / "lib"
if str(REPO_LIB) not in sys.path:
    sys.path.insert(0, str(REPO_LIB))

from s3_epoch import EpochStore, S3Client
from backends.base import BackendConfigError, BackendEpochConflictError, BackendOpError
from backends.zfs import LocalZfsEpochAuthority, ZfsStorageBackend
from backends.zfs_daemon import ZfsReplicationDaemon
from backends.zfs_lease import (
    CommandFenceHook,
    FileCasRecordStore,
    LeaseEpochAuthority,
    LeasePolicy,
    S3EpochCasRecordStore,
    ZfsLeaseWatchdog,
    compute_s3_lease_cost,
    reconcile_returning_primary,
)
from backends.zfs_repl import SshZfsRunner, ZfsReplicator
from test_zfs_backend_unit import FakeZfsRunner


def _fake_pipe_factory(src_runner: FakeZfsRunner, dst_runner: FakeZfsRunner):
    def pipe(send_argv, recv_argv, *, max_bytes=None, **kwargs):
        src_spec = send_argv[-1]
        dst_ds = recv_argv[-1]
        _src_ds, snap_short = src_spec.split("@", 1)
        guid = src_runner.snapshots[src_spec]["guid"]
        if dst_ds not in dst_runner.datasets:
            dst_runner.datasets[dst_ds] = {
                "type": "filesystem", "mounted": "no", "readonly": "on",
                "canmount": "noauto", "encryption": "off", "encryptionroot": "-",
                "keystatus": "-", "receive_resume_token": "-", "mountpoint": "none",
            }
        dst_runner.snapshots[f"{dst_ds}@{snap_short}"] = {"guid": guid, "creation": str(int(time.time())), "used": "0", "clones": []}
        return (4096, 1.5)
    return pipe


class TestPhase3Consolidated(unittest.TestCase):
    def setUp(self) -> None:
        self.s3_srv = LocalS3CasServer()
        self.s3_srv.start()
        self.client = S3Client(
            endpoint=self.s3_srv.endpoint,
            bucket="local-cas-test",
            access_key="test-ak",
            secret_key="test-sk",
            timeout=5,
        )
        self.s3_cas = S3EpochCasRecordStore(EpochStore(self.client))

    def tearDown(self) -> None:
        self.s3_srv.stop()

    def test_01_monotonic_observation_no_wall_clock_and_live_holder_aborts_takeover(self) -> None:
        mono = [100.0]
        pol = LeasePolicy(lease_ttl_secs=10.0, renew_interval_secs=3.0, safety_margin_secs=2.0, takeover_margin_secs=2.0, observe_poll_secs=2.0)

        def adv_sleep(sec: float) -> None:
            mono[0] += sec

        auth = LeaseEpochAuthority(self.s3_cas, pol, lease_group="host-grp-1", mono_fn=lambda: mono[0], sleep_fn=adv_sleep)
        rec1, _, ls1 = auth.acquire_or_promote("bot-a", "host-1")
        self.assertEqual(rec1["scope"], "host-grp-1")
        self.assertEqual(rec1["epoch"], 1)

        # Case A: Automatic unplanned takeover OFF by default (no fence_hook and manual_override=False)!
        with self.assertRaises(BackendConfigError):
            auth.unplanned_takeover("bot-a", "host-2")

        # Case B: Live holder renews during challenger's monotonic observation -> immediate conflict!
        def renewing_sleep(sec: float) -> None:
            mono[0] += sec
            auth.renew_lease("bot-a", "host-1", 1, ls1.promote_id, ls1.lease_id)

        challenger_live = LeaseEpochAuthority(self.s3_cas, pol, lease_group="host-grp-1", mono_fn=lambda: mono[0], sleep_fn=renewing_sleep)
        with self.assertRaises(BackendEpochConflictError):
            challenger_live.unplanned_takeover("bot-a", "host-2", manual_override=True)

        # Case C: Holder stops renewing -> challenger observes unchanged record for TTL+margin (12s) on its OWN monotonic clock -> succeeds!
        t_before = mono[0]
        cur_, _, _ = auth.acquire_or_promote.__self__.get_owner("bot-a") if False else (None, None, None)
        cur_ = auth.get_owner("bot-a")[0]
        rec2, _, _ = auth.unplanned_takeover("bot-a", "host-2", manual_override=True, operator_confirmed_old_owner_down=True,
                                            confirmed_owner=cur_["owner"], confirmed_epoch=cur_["epoch"], confirmed_lease_id=cur_["lease_id"])
        self.assertEqual(rec2["epoch"], 2)
        self.assertEqual(rec2["owner"], "host-2")
        self.assertGreaterEqual(mono[0] - t_before, 12.0)

    def test_02_external_fence_hook_and_concurrent_s3_cas_takeover(self) -> None:
        fenced_calls = []

        class RecordingFenceHook:
            name = "test-stonith"
            def fence(self, target_host: str, lease_scope: str, epoch: int) -> bool:
                fenced_calls.append((target_host, lease_scope, epoch))
                return True

        pol = LeasePolicy(lease_ttl_secs=0.3, renew_interval_secs=0.1, safety_margin_secs=0.05, takeover_margin_secs=0.05, observe_poll_secs=0.05)
        base_auth = LeaseEpochAuthority(self.s3_cas, pol, lease_group="grp-race")
        base_auth.acquire_or_promote("bot-1", "host-dead")

        # 6 concurrent challengers with external fence hook race after monotonic observation
        winners, conflicts = [], []
        barrier = threading.Barrier(6)

        def racer(i: int) -> None:
            a = LeaseEpochAuthority(self.s3_cas, pol, lease_group="grp-race", fence_hook=RecordingFenceHook())
            barrier.wait()
            try:
                r, _, _ = a.unplanned_takeover("bot-1", f"cand-{i}")
                winners.append(r["owner"])
            except BackendEpochConflictError:
                conflicts.append(i)

        threads = [threading.Thread(target=racer, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(winners), 1)
        self.assertEqual(len(conflicts), 5)
        self.assertGreaterEqual(len(fenced_calls), 1)
        self.assertEqual(fenced_calls[0], ("host-dead", "grp-race", 1))

        # CommandFenceHook runs real command and fails closed on non-zero rc
        ok_hook = CommandFenceHook([sys.executable, "-c", "import sys; sys.exit(0)"])
        self.assertTrue(ok_hook.fence("h1", "g1", 1))
        bad_hook = CommandFenceHook([sys.executable, "-c", "import sys; sys.exit(1)"])
        with self.assertRaises(BackendOpError):
            bad_hook.fence("h1", "g1", 1)

    def test_03_per_group_lease_cost_math_for_38_datasets(self) -> None:
        c60 = compute_s3_lease_cost(num_datasets=38, num_lease_groups=1, renew_interval_secs=20.0)
        self.assertEqual(c60["per_group_puts_month"], 129600)
        self.assertEqual(c60["per_group_usd_month_after_free_tier"], 0.0)
        self.assertEqual(c60["per_group_usd_month_paid"], 0.58)
        self.assertEqual(c60["reduction_factor"], 38.0)

        c5 = compute_s3_lease_cost(num_datasets=38, num_lease_groups=1, renew_interval_secs=5.0)
        self.assertGreater(c5["per_dataset_usd_month_after_free_tier"], 80.0)
        self.assertEqual(c5["per_group_usd_month_after_free_tier"], 0.0)

    def test_04_dose548_settle_window_replay_and_same_host_blocked(self) -> None:
        mono = [200.0]
        slept = []
        pol = LeasePolicy(lease_ttl_secs=10.0, renew_interval_secs=3.0, safety_margin_secs=2.0, takeover_margin_secs=2.0, settle_window_secs=3.0)

        def fake_sleep(sec: float) -> None:
            slept.append(sec)
            mono[0] += sec

        auth = LeaseEpochAuthority(self.s3_cas, pol, mono_fn=lambda: mono[0], sleep_fn=fake_sleep)
        rec1, _, ls1 = auth.acquire_or_promote("bot-s", "host-1", promote_id="pid-fixed")

        # Same host second process CANNOT bypass active lease
        with self.assertRaises(BackendEpochConflictError):
            auth.acquire_or_promote("bot-s", "host-1")

        # Release lease -> replay of old promote_id MUST FAIL
        self.assertTrue(auth._release_after_session_fence("bot-s", "host-1", rec1["epoch"], ls1.lease_id))
        with self.assertRaises(BackendEpochConflictError):
            auth.acquire_or_promote("bot-s", "host-1", promote_id="pid-fixed")

        # Restart settle window fires on is_restart=True when owner==host_id
        auth.acquire_or_promote("bot-s", "host-1")
        slept.clear()
        with self.assertRaises(BackendEpochConflictError):
            auth.acquire_or_promote("bot-s", "host-1", is_restart=True)
        self.assertEqual(slept, [3.0])

    def test_05_two_thread_watchdog_blocked_renewal_still_fences_and_group_datasets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            runner = FakeZfsRunner(pool="tank")
            storage = ZfsStorageBackend(
                pool="tank", parent_dataset="ks", mount_root=os.path.join(td, "mnt"),
                runner=runner, epoch_authority=LocalZfsEpochAuthority(os.path.join(td, "ep")),
                zfs_cfg={"encryption": {"enabled": False}},
            )
            for ds in ("bot-1", "bot-2"):
                storage.ensure_dataset(ds, master_key=None)
                storage.promote_mount(ds, "host-1", 1, f"pid-{ds}", None)

            class HangingStore(FileCasRecordStore):
                def __init__(self, d):
                    super().__init__(d)
                    self.hang = False
                def get(self, scope):
                    if self.hang:
                        time.sleep(1.5)
                    return super().get(scope)

            hs = HangingStore(os.path.join(td, "cas"))
            pol = LeasePolicy(lease_ttl_secs=0.5, renew_interval_secs=0.1, safety_margin_secs=0.2, takeover_margin_secs=0.1)
            auth = LeaseEpochAuthority(hs, pol, lease_group="host-grp")
            _, _, ls = auth.acquire_or_promote("bot-1", "host-1")
            hs.hang = True

            wd = ZfsLeaseWatchdog(
                authority=auth, storage=storage, dataset="bot-1", datasets=["bot-1", "bot-2"],
                lease=ls, poll_interval_secs=0.05,
            )
            t0 = time.monotonic()
            wd.start()
            while not wd.fenced and (time.monotonic() - t0) < 1.0:
                time.sleep(0.03)
            elapsed = time.monotonic() - t0
            wd.stop(timeout=2.0)
            self.assertTrue(wd.fenced)
            self.assertLess(elapsed, 0.9)
            for ds in ("bot-1", "bot-2"):
                self.assertEqual(storage.get_prop(f"tank/ks/{ds}", "mounted"), "no")
                self.assertEqual(storage.get_prop(f"tank/ks/{ds}", "readonly"), "on")

    def test_06_quarantine_daemon_and_ssh_controlmaster_argv(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            r_a, r_b = FakeZfsRunner(pool="pa"), FakeZfsRunner(pool="pb")
            st_a = ZfsStorageBackend(pool="pa", parent_dataset="ks", mount_root=os.path.join(td, "ma"), runner=r_a, epoch_authority=LocalZfsEpochAuthority(os.path.join(td, "ea")), zfs_cfg={"encryption": {"enabled": False}})
            st_b = ZfsStorageBackend(pool="pb", parent_dataset="ks", mount_root=os.path.join(td, "mb"), runner=r_b, epoch_authority=LocalZfsEpochAuthority(os.path.join(td, "eb")), zfs_cfg={"encryption": {"enabled": False}})
            st_a.ensure_dataset("bot-d", master_key=None)
            st_a.promote_mount("bot-d", "host-a", 1, "pid-a", None)

            # Replication daemon runs 2 cycles cleanly
            repl_ab = ZfsReplicator(src_runner=r_a, dst_runner=r_b, pipe_fn=_fake_pipe_factory(r_a, r_b))
            daemon = ZfsReplicationDaemon(
                dataset="bot-d", src_storage=st_a, dst_ds="pb/ks/bot-d", peer_id="host-b",
                replicator=repl_ab, interval_secs=0.01,
            )
            dres = daemon.run_forever(max_cycles=2, install_signals=False)
            self.assertTrue(dres["ok"])
            self.assertEqual(dres["cycles"], 2)

            # SSH ControlMaster argv check
            ssh_r = SshZfsRunner("lab@127.0.0.1", use_sudo=True, control_master=True, control_persist="60s")
            argv = ssh_r._resolve_argv(["zfs", "send", "-w", "tank/ds@s1"])
            self.assertIn("ControlMaster=auto", argv)
            self.assertIn("ControlPersist=60s", argv)
            idx = argv.index("--")
            self.assertEqual(argv[idx + 1], "lab@127.0.0.1")
            self.assertEqual(argv[idx + 2], "sudo -n zfs send -w tank/ds@s1")

    def test_07_cli_parser_has_replicate_handover_takeover_repl_daemon(self) -> None:
        import grailctl_cli
        p = grailctl_cli.build_parser()
        a1 = p.parse_args(["replicate", "--backend", "zfs", "--dataset", "bot-a", "--dst-dataset", "p2/ks/bot-a", "--peer-id", "node-b"])
        self.assertEqual(a1.cmd, "replicate")
        a2 = p.parse_args(["takeover", "--backend", "zfs", "--dataset", "bot-a", "--manual-override"])
        self.assertEqual(a2.cmd, "takeover")
        self.assertTrue(a2.manual_override)
        a3 = p.parse_args(["repl-daemon", "--backend", "zfs", "--dataset", "bot-a", "--dst-dataset", "p2/ks/bot-a", "--peer-id", "node-b", "--max-cycles", "1"])
        self.assertEqual(a3.cmd, "repl-daemon")


    def test_08_codex_r5_p0_holder_ttl_and_missing_record_takeover(self) -> None:
        mono = [1000.0]
        def adv(sec: float) -> None:
            mono[0] += sec
        pol_60 = LeasePolicy(lease_ttl_secs=60.0, renew_interval_secs=20.0, safety_margin_secs=10.0, takeover_margin_secs=10.0, observe_poll_secs=5.0)
        pol_6 = LeasePolicy(lease_ttl_secs=6.0, renew_interval_secs=2.0, safety_margin_secs=1.0, takeover_margin_secs=10.0, observe_poll_secs=5.0)
        auth_a = LeaseEpochAuthority(self.s3_cas, pol_60, lease_group="grp-ttl", mono_fn=lambda: mono[0], sleep_fn=adv)
        auth_b = LeaseEpochAuthority(self.s3_cas, pol_6, lease_group="grp-ttl", mono_fn=lambda: mono[0], sleep_fn=adv)

        # Missing record on witness MUST be rejected by unplanned_takeover!
        with self.assertRaises(BackendConfigError):
            auth_b.unplanned_takeover("bot-x", "host-b", manual_override=True, operator_confirmed_old_owner_down=True)

        # Host A acquires 60s lease; Host B (configured with 6s TTL) MUST observe >= max(6, 60) + 10 = 70s!
        auth_a.acquire_or_promote("bot-x", "host-a")
        t0 = mono[0]
        cur_ = auth_b.get_owner("bot-x")[0]
        rec2, _, _ = auth_b.unplanned_takeover("bot-x", "host-b", manual_override=True, operator_confirmed_old_owner_down=True,
                                              confirmed_owner=cur_["owner"], confirmed_epoch=cur_["epoch"], confirmed_lease_id=cur_["lease_id"])
        self.assertEqual(rec2["owner"], "host-b")
        self.assertGreaterEqual(mono[0] - t0, 70.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
