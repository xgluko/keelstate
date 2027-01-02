#!/usr/bin/env python3
"""Live OpenZFS 2.4.5 Phase 3 integration tests + SSH/WAN handover benchmark on the lab host.

Tests:
  1. Local HTTP S3 CAS witness (real s3_epoch.EpochStore) + network partition monotonic self-fence + unplanned takeover.
  2. Paused (SIGSTOP) primary empirical demonstration + SIGCONT self-fence + zero-copy divergence quarantine & reverse resync.
  3. 6-way concurrent unplanned takeover race against real CAS -> strictly 1 winner.
  4. SSH transport (localhost SSH) + emulated WAN latency/bandwidth handover benchmark -> wan_handover_bench.json.
"""
from __future__ import annotations

import json
import multiprocessing as mp
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_LIB = Path(__file__).resolve().parents[1] / "lib"
if str(REPO_LIB) not in sys.path:
    sys.path.insert(0, str(REPO_LIB))

from s3_epoch import EpochStore, S3Client
from backends.base import BackendEpochConflictError
from backends.zfs import LocalZfsEpochAuthority, SubprocessZfsRunner, ZfsStorageBackend
from backends.zfs_lease import (
    FileCasRecordStore,
    LeaseEpochAuthority,
    LeasePolicy,
    S3EpochCasRecordStore,
    ZfsLeaseWatchdog,
    reconcile_returning_primary,
)
from backends.zfs_repl import SshZfsRunner, ZfsReplicator
from local_s3_cas_server import LocalS3CasServer  # not test_zfs_lease_unit: that installs the private test gate


def _watchdog_child(cas_dir: str, pool: str, mnt: str, ds_name: str, host: str, ready_file: str, fenced_file: str) -> None:
    """Standalone child process holding an active ZfsLeaseWatchdog (target for SIGSTOP/SIGCONT)."""
    runner = SubprocessZfsRunner(use_sudo=True)
    storage = ZfsStorageBackend(pool=pool, parent_dataset="ks", mount_root=mnt, runner=runner, epoch_authority=LocalZfsEpochAuthority(os.path.join(cas_dir, "local_ep")), zfs_cfg={"encryption": {"enabled": False}})
    pol = LeasePolicy(lease_ttl_secs=1.8, renew_interval_secs=0.5, safety_margin_secs=0.4, takeover_margin_secs=0.4, observe_poll_secs=0.2)
    auth = LeaseEpochAuthority(FileCasRecordStore(cas_dir), pol)
    rec, _, ls = auth.acquire_or_promote(ds_name, host)
    storage.promote_mount(ds_name, host, rec["epoch"], rec["promote_id"], None)
    wd = ZfsLeaseWatchdog(authority=auth, storage=storage, dataset=ds_name, lease=ls, poll_interval_secs=0.1)
    wd.start()
    Path(ready_file).write_text(json.dumps({"epoch": rec["epoch"], "pid": os.getpid()}))
    while not wd.fenced:
        time.sleep(0.05)
    Path(fenced_file).write_text(json.dumps({"fenced": True, "reason": wd.fence_reason}))


def _takeover_racer(cas_dir: str, ds_name: str, host: str, out_q: mp.Queue) -> None:
    pol = LeasePolicy(lease_ttl_secs=0.6, renew_interval_secs=0.2, safety_margin_secs=0.1, takeover_margin_secs=0.1, observe_poll_secs=0.1)
    auth = LeaseEpochAuthority(FileCasRecordStore(cas_dir), pol)
    try:
        c_ = auth.get_owner(ds_name)[0]
        rec, _, _ = auth.unplanned_takeover(ds_name, host, manual_override=True, operator_confirmed_old_owner_down=True, confirmed_owner=c_["owner"], confirmed_epoch=c_["epoch"], confirmed_lease_id=c_["lease_id"])
        out_q.put(("WIN", host, rec["epoch"]))
    except BackendEpochConflictError:
        out_q.put(("CONFLICT", host, None))


class TestZfsPhase3Live(unittest.TestCase):
    POOL_A = "ks_p3_a"
    POOL_B = "ks_p3_b"
    VDEV_DIR = Path("/tmp/ks-p3-vdevs")
    MNT_A = ""
    MNT_B = ""
    RUNNER: SubprocessZfsRunner

    @classmethod
    def setUpClass(cls) -> None:
        cls.RUNNER = SubprocessZfsRunner(use_sudo=True)
        existing = subprocess.run(["zpool", "list", "-H", "-o", "name"], capture_output=True, text=True).stdout.splitlines()
        for p in (cls.POOL_A, cls.POOL_B):
            if p in existing:
                raise RuntimeError(f"Pool {p} already exists; refusing to overwrite")
        cls.tmp = tempfile.TemporaryDirectory(prefix="ks-p3-")
        cls.MNT_A = os.path.join(cls.tmp.name, "mnt_a")
        cls.MNT_B = os.path.join(cls.tmp.name, "mnt_b")
        os.makedirs(cls.MNT_A, exist_ok=True)
        os.makedirs(cls.MNT_B, exist_ok=True)
        subprocess.run(["sudo", "-n", "mkdir", "-p", str(cls.VDEV_DIR)], check=True)
        for p in (cls.POOL_A, cls.POOL_B):
            vdev = cls.VDEV_DIR / f"{p}.img"
            subprocess.run(["sudo", "-n", "truncate", "-s", "1024M", str(vdev)], check=True)
            subprocess.run(
                ["sudo", "-n", "zpool", "create", "-f", "-o", "ashift=12", "-O", "mountpoint=none", "-O", "compression=lz4", p, str(vdev)],
                check=True,
            )
            subprocess.run(["sudo", "-n", "zfs", "create", "-o", "canmount=off", "-o", "mountpoint=none", f"{p}/ks"], check=True)

    @classmethod
    def tearDownClass(cls) -> None:
        for p in (cls.POOL_A, cls.POOL_B):
            subprocess.run(["sudo", "-n", "zpool", "destroy", "-f", p], check=False)
        subprocess.run(["sudo", "-n", "rm", "-rf", str(cls.VDEV_DIR)], check=False)
        cls.tmp.cleanup()

    def test_01_local_s3_cas_partition_self_fence_and_takeover(self) -> None:
        srv = LocalS3CasServer()
        srv.start()
        try:
            client = S3Client(endpoint=srv.endpoint, bucket="ks-p3-local", access_key="ak", secret_key="sk", timeout=2)
            s3_cas = S3EpochCasRecordStore(EpochStore(client))
            pol = LeasePolicy(lease_ttl_secs=1.5, renew_interval_secs=0.4, safety_margin_secs=0.3, takeover_margin_secs=0.3, observe_poll_secs=0.2)
            auth = LeaseEpochAuthority(s3_cas, pol)

            st_a = ZfsStorageBackend(pool=self.POOL_A, parent_dataset="ks", mount_root=self.MNT_A, runner=self.RUNNER, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp.name, "ep_a")), zfs_cfg={"encryption": {"enabled": True}})
            st_b = ZfsStorageBackend(pool=self.POOL_B, parent_dataset="ks", mount_root=self.MNT_B, runner=self.RUNNER, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp.name, "ep_b")), zfs_cfg={"encryption": {"enabled": True}})
            pw = b"phase3-s3-cas-passphrase"
            st_a.ensure_dataset("bot-s3", master_key=pw)
            rec1, _, ls1 = auth.acquire_or_promote("bot-s3", "node-a")
            st_a.promote_mount("bot-s3", "node-a", rec1["epoch"], rec1["promote_id"], pw)

            # Replicate initial snap to node-b
            self.RUNNER.run(["zfs", "snapshot", f"{self.POOL_A}/ks/bot-s3@ks-init"])
            repl = ZfsReplicator(src_runner=self.RUNNER, dst_runner=self.RUNNER)
            repl.replicate_snapshot(src_ds=f"{self.POOL_A}/ks/bot-s3", dst_ds=f"{self.POOL_B}/ks/bot-s3", snap_short="ks-init", peer_id="node-b", raw=True, dst_mountpoint=st_b.mountpoint_for("bot-s3"))

            wd = ZfsLeaseWatchdog(authority=auth, storage=st_a, dataset="bot-s3", lease=ls1, poll_interval_secs=0.1)
            wd.start()
            time.sleep(0.8)
            self.assertGreaterEqual(wd.renew_count, 1)

            # Simulate network partition to S3 CAS witness!
            srv.partitioned = True
            t0 = time.monotonic()
            while not wd.fenced and (time.monotonic() - t0) < 6.0:
                time.sleep(0.1)
            wd.stop()
            self.assertTrue(wd.fenced, "Primary watchdog must self-fence on witness partition")
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-s3", "mounted"), "no")
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-s3", "readonly"), "on")

            # Heal witness for node-b; wait past lease_ttl + skew -> node-b takes over via S3 CAS!
            srv.partitioned = False
            time.sleep(1.5)
            c_ = auth.get_owner("bot-s3")[0]
            rec2, _, _ = auth.unplanned_takeover("bot-s3", "node-b", manual_override=True, operator_confirmed_old_owner_down=True, confirmed_owner=c_["owner"], confirmed_epoch=c_["epoch"], confirmed_lease_id=c_["lease_id"])
            self.assertEqual(rec2["epoch"], 2)
            self.assertEqual(rec2["owner"], "node-b")
            st_b.promote_mount("bot-s3", "node-b", rec2["epoch"], rec2["promote_id"], pw)
            self.assertEqual(st_b.get_prop(f"{self.POOL_B}/ks/bot-s3", "mounted"), "yes")
            st_b.unmount("bot-s3", "node-b", 2, flush_first=False)
        finally:
            srv.stop()

    def test_02_sigstop_paused_primary_empirical_boundary_and_quarantine(self) -> None:
        cas_dir = os.path.join(self.tmp.name, "cas_sigstop")
        st_a = ZfsStorageBackend(pool=self.POOL_A, parent_dataset="ks", mount_root=self.MNT_A, runner=self.RUNNER, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp.name, "ep_a2")), zfs_cfg={"encryption": {"enabled": False}})
        st_b = ZfsStorageBackend(pool=self.POOL_B, parent_dataset="ks", mount_root=self.MNT_B, runner=self.RUNNER, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp.name, "ep_b2")), zfs_cfg={"encryption": {"enabled": False}})
        st_a.ensure_dataset("bot-stop", master_key=None)
        self.RUNNER.run(["zfs", "snapshot", f"{self.POOL_A}/ks/bot-stop@ks-common"])
        repl = ZfsReplicator(src_runner=self.RUNNER, dst_runner=self.RUNNER)
        repl.replicate_snapshot(src_ds=f"{self.POOL_A}/ks/bot-stop", dst_ds=f"{self.POOL_B}/ks/bot-stop", snap_short="ks-common", peer_id="node-b", raw=False, dst_mountpoint=st_b.mountpoint_for("bot-stop"))

        ready_f = os.path.join(self.tmp.name, "ready.json")
        fenced_f = os.path.join(self.tmp.name, "fenced.json")
        proc = mp.Process(target=_watchdog_child, args=(cas_dir, self.POOL_A, self.MNT_A, "bot-stop", "node-a", ready_f, fenced_f))
        proc.start()
        try:
            for _ in range(100):
                if os.path.exists(ready_f):
                    break
                time.sleep(0.05)
            self.assertTrue(os.path.exists(ready_f))
            # Write a diverged file on node-a, then FREEZE node-a's watchdog with SIGSTOP!
            subprocess.run(["sudo", "-n", "sh", "-c", f"echo 'stale-before-stop' > {self.MNT_A}/bot-stop/diverged.txt"], check=True)
            os.kill(proc.pid, signal.SIGSTOP)

            # Wait past lease_ttl (3.0s) + clock_skew (0.8s)
            time.sleep(4.2)
            pol = LeasePolicy(lease_ttl_secs=3.0, renew_interval_secs=0.7, safety_margin_secs=0.8, takeover_margin_secs=0.8)
            auth = LeaseEpochAuthority(FileCasRecordStore(cas_dir), pol)
            c_ = auth.get_owner("bot-stop")[0]
            rec2, _, _ = auth.unplanned_takeover("bot-stop", "node-b", manual_override=True, operator_confirmed_old_owner_down=True, confirmed_owner=c_["owner"], confirmed_epoch=c_["epoch"], confirmed_lease_id=c_["lease_id"])
            self.assertEqual(rec2["epoch"], 2)
            self.assertEqual(rec2["owner"], "node-b")

            # EMPIRICAL PROOF OF USERSPACE BOUNDARY: while SIGSTOPped, node-a is STILL mounted!
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-stop", "mounted"), "yes")

            # Node-b mounts RW and writes authoritative epoch-2 data
            st_b.promote_mount("bot-stop", "node-b", 2, rec2["promote_id"], None)
            subprocess.run(["sudo", "-n", "sh", "-c", f"echo 'auth-epoch-2' > {self.MNT_B}/bot-stop/auth.txt"], check=True)
            self.RUNNER.run(["zfs", "snapshot", f"{self.POOL_B}/ks/bot-stop@ks-e2"])

            # Resume node-a with SIGCONT -> watchdog immediately detects expired monotonic deadline & self-fences!
            os.kill(proc.pid, signal.SIGCONT)
            proc.join(timeout=6.0)
            self.assertTrue(os.path.exists(fenced_f), "Resumed watchdog must self-fence immediately")
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-stop", "mounted"), "no")
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-stop", "readonly"), "on")

            # Returning old primary reconciles: zero-copy quarantine + reverse resync, stays strictly readonly=on!
            q_res = reconcile_returning_primary(
                dataset="bot-stop",
                local_host="node-a",
                local_storage=st_a,
                auth_storage=st_b,
                authority=auth,
                auth_latest_snap_short="ks-e2",
            )
            self.assertEqual(q_res["mode"], "zero_copy_quarantine_incremental")
            self.assertTrue(st_a.dataset_exists(q_res["quarantine_dataset"]))
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-stop", "readonly"), "on")
            self.assertEqual(st_a.get_prop(f"{self.POOL_A}/ks/bot-stop", "mounted"), "no")
            st_b.unmount("bot-stop", "node-b", 2, flush_first=False)
        finally:
            if proc.is_alive():
                try:
                    os.kill(proc.pid, signal.SIGCONT)
                except OSError:
                    pass
                proc.terminate()
                proc.join(timeout=3.0)

    def test_03_concurrent_takeover_6_processes_strictly_one_winner(self) -> None:
        cas_dir = os.path.join(self.tmp.name, "cas_race")
        pol = LeasePolicy(lease_ttl_secs=0.6, renew_interval_secs=0.2, safety_margin_secs=0.1, takeover_margin_secs=0.1, observe_poll_secs=0.1)
        auth = LeaseEpochAuthority(FileCasRecordStore(cas_dir), pol)
        auth.acquire_or_promote("bot-race", "dead-primary")
        time.sleep(1.5)  # past lease_ttl + clock_skew

        q: mp.Queue = mp.Queue()
        procs = [mp.Process(target=_takeover_racer, args=(cas_dir, "bot-race", f"candidate-{i}", q)) for i in range(6)]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=10.0)
        results = [q.get_nowait() for _ in range(6)]
        wins = [r for r in results if r[0] == "WIN"]
        conflicts = [r for r in results if r[0] == "CONFLICT"]
        self.assertEqual(len(wins), 1, f"Expected 1 winner, got {results}")
        self.assertEqual(len(conflicts), 5)

    def test_04_ssh_transport_and_emulated_wan_handover_bench(self) -> None:
        # Verify localhost SSH works (or use current user@127.0.0.1 with BatchMode=yes)
        ssh_target = f"{os.environ.get('USER', 'lab')}@127.0.0.1"
        ssh_runner = SshZfsRunner(ssh_target, use_sudo=True, control_master=True, control_persist="60s")
        chk = ssh_runner.run(["zfs", "list", "-H", "-o", "name", self.POOL_B], check=False)
        ssh_available = (chk.returncode == 0)

        st_a = ZfsStorageBackend(pool=self.POOL_A, parent_dataset="ks", mount_root=self.MNT_A, runner=self.RUNNER, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp.name, "ep_a")), zfs_cfg={"encryption": {"enabled": True}})
        pw = b"wan-bench-passphrase"
        st_a.ensure_dataset("bot-wan", master_key=pw)
        st_a.promote_mount("bot-wan", "node-a", 1, "pid-wan", pw)

        # Create 80 MB base dataset + 16 MB handover delta (realistic hot delta)
        subprocess.run(["sudo", "-n", "dd", "if=/dev/urandom", f"of={self.MNT_A}/bot-wan/base.bin", "bs=1M", "count=80", "status=none"], check=True)
        self.RUNNER.run(["zfs", "snapshot", f"{self.POOL_A}/ks/bot-wan@ks-base"])

        dst_runner = ssh_runner if ssh_available else self.RUNNER
        repl = ZfsReplicator(src_runner=self.RUNNER, dst_runner=dst_runner)
        base_res = repl.replicate_snapshot(
            src_ds=f"{self.POOL_A}/ks/bot-wan", dst_ds=f"{self.POOL_B}/ks/bot-wan", snap_short="ks-base",
            peer_id="node-b", raw=True, dst_mountpoint=os.path.join(self.MNT_B, "bot-wan"),
        )

        # Benchmark final handover delta (16 MB) across LAN, SSH, and emulated WAN profiles
        profiles = [
            ("local_pipe_lan", self.RUNNER, 0.0, None),
            ("ssh_loopback_unthrottled", dst_runner, 0.0, None),
            ("ssh_wan_20ms_100mbps", dst_runner, 20.0, 100.0),
            ("ssh_wan_50ms_25mbps", dst_runner, 50.0, 25.0),
        ]
        bench_rows = []
        for idx, (label, d_run, rtt_ms, bw_mbps) in enumerate(profiles, start=1):
            # Write fresh 16 MB delta
            subprocess.run(["sudo", "-n", "dd", "if=/dev/urandom", f"of={self.MNT_A}/bot-wan/delta_{idx}.bin", "bs=1M", "count=16", "status=none"], check=True)
            snap_short = f"ks-delta-{idx}"
            t_start = time.perf_counter()
            self.RUNNER.run(["zfs", "snapshot", f"{self.POOL_A}/ks/bot-wan@{snap_short}"])
            r_inst = ZfsReplicator(src_runner=self.RUNNER, dst_runner=d_run)
            rep = r_inst.replicate_snapshot(
                src_ds=f"{self.POOL_A}/ks/bot-wan", dst_ds=f"{self.POOL_B}/ks/bot-wan", snap_short=snap_short,
                peer_id="node-b", raw=True, latency_ms=rtt_ms, bandwidth_mbps=bw_mbps,
            )
            total_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
            bench_rows.append({
                "profile": label,
                "transport": "ssh" if isinstance(d_run, SshZfsRunner) else "local_pipe",
                "emulated_rtt_ms": rtt_ms,
                "emulated_bw_mbps": bw_mbps,
                "bytes_sent": rep["bytes"],
                "send_recv_ms": rep["duration_ms"],
                "total_delta_handover_ms": total_ms,
                "effective_mbps": round((rep["bytes"] * 8.0 / 1_000_000.0) / max(0.001, rep["duration_ms"] / 1000.0), 2),
            })

        out = {
            "ssh_loopback_available": ssh_available,
            "base_seed_bytes": base_res["bytes"],
            "base_seed_ms": base_res["duration_ms"],
            "delta_size_mib": 16,
            "profiles": bench_rows,
        }
        out_path = os.environ.get("KS_WAN_BENCH_OUT", "/tmp/wan_handover_bench.json")
        Path(out_path).write_text(json.dumps(out, indent=2))
        ssh_runner.close()
        st_a.unmount("bot-wan", "node-a", 1, flush_first=False)
        self.assertEqual(len(bench_rows), 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
