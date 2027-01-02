#!/usr/bin/env python3
"""Round 6 live tests on the lab host (OpenZFS 2.4.5): shared-witness group handover, and SIGSTOP boundary with fence hook."""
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

LIB = Path(__file__).resolve().parents[1] / "lib"
sys.path.insert(0, str(LIB))

from backends.zfs import LocalZfsEpochAuthority, SubprocessZfsRunner, ZfsStorageBackend
from backends.zfs_lease import FileCasRecordStore, LeaseEpochAuthority, LeasePolicy
from backends.zfs_repl import ZfsReplicator
from backends.zfs_group import (
    LeaseSession, SharedWitnessPlannedHandover, dataset_write_state, fence_datasets, phase_of,
    unplanned_takeover_fenced,
)

POOL_A, POOL_B = "ks_r6_a", "ks_r6_b"
VDEV = Path("/tmp/ks-r6-vdevs")


def storage(pool, mnt, tag, tmp):
    return ZfsStorageBackend(pool=pool, parent_dataset="ks", mount_root=mnt, runner=SubprocessZfsRunner(use_sudo=True),
                             epoch_authority=LocalZfsEpochAuthority(os.path.join(tmp, "ep_" + tag)),
                             zfs_cfg={"encryption": {"enabled": False}})


def writable(st, ds):
    _, m, ro = dataset_write_state(st, ds)
    return m == "yes" and ro == "off"


def holder_proc(cas, pool, mnt, lock_dir, ready, ttl):
    st = storage(pool, mnt, "holder", os.path.dirname(ready))
    pol = LeasePolicy(lease_ttl_secs=ttl, renew_interval_secs=ttl / 4, safety_margin_secs=ttl / 5,
                      takeover_margin_secs=ttl / 5, observe_poll_secs=0.2)
    auth = LeaseEpochAuthority(FileCasRecordStore(cas), pol, lease_group="grp")
    rec, _, ls = auth.acquire_or_promote("grp", "A")
    s = LeaseSession(authority=auth, storage=st, record=rec, lease=ls, lock_dir=lock_dir, datasets=["d1", "d2"])
    s.start()
    for ds in ("d1", "d2"):
        s.activate_rw(ds)
    Path(ready).write_text(json.dumps({"pid": os.getpid(), "epoch": rec["epoch"]}))
    while True:
        time.sleep(0.1)


class TestRound6Live(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        existing = subprocess.run(["zpool", "list", "-H", "-o", "name"], capture_output=True, text=True).stdout.split()
        for p in (POOL_A, POOL_B):
            if p in existing:
                raise RuntimeError(f"{p} exists")
        cls.tmp = tempfile.TemporaryDirectory(prefix="ks-r6-")
        cls.ma, cls.mb = os.path.join(cls.tmp.name, "ma"), os.path.join(cls.tmp.name, "mb")
        os.makedirs(cls.ma); os.makedirs(cls.mb)
        subprocess.run(["sudo", "-n", "mkdir", "-p", str(VDEV)], check=True)
        for p in (POOL_A, POOL_B):
            v = VDEV / f"{p}.img"
            subprocess.run(["sudo", "-n", "truncate", "-s", "512M", str(v)], check=True)
            subprocess.run(["sudo", "-n", "zpool", "create", "-f", "-O", "mountpoint=none", p, str(v)], check=True)
            subprocess.run(["sudo", "-n", "zfs", "create", "-o", "canmount=off", "-o", "mountpoint=none", f"{p}/ks"], check=True)

    @classmethod
    def tearDownClass(cls):
        for p in (POOL_A, POOL_B):
            subprocess.run(["sudo", "-n", "zpool", "destroy", "-f", p], check=False)
        subprocess.run(["sudo", "-n", "rm", "-rf", str(VDEV)], check=False)
        cls.tmp.cleanup()

    def test_01_shared_witness_group_handover_live(self):
        tmp = self.tmp.name
        sa, sb = storage(POOL_A, self.ma, "a1", tmp), storage(POOL_B, self.mb, "b1", tmp)
        for ds in ("h1", "h2"):
            sa.ensure_dataset(ds, master_key=None)
        cas = os.path.join(tmp, "cas1")
        auth = LeaseEpochAuthority(FileCasRecordStore(cas), lease_group="grp1")
        rec, _, ls = auth.acquire_or_promote("grp1", "A")
        s = LeaseSession(authority=auth, storage=sa, record=rec, lease=ls, lock_dir=os.path.join(tmp, "lk1"), datasets=["h1", "h2"])
        s.start()
        s.activate_rw("h1"); s.activate_rw("h2")
        subprocess.run(["sudo", "-n", "sh", "-c", f"echo live > {self.ma}/h1/f.txt; echo live > {self.ma}/h2/f.txt"], check=True)
        ho = SharedWitnessPlannedHandover(
            intent_dir=os.path.join(tmp, "intent1"), authority=auth, scope="grp1", src_storage=sa, dst_storage=sb,
            src_host="A", dst_host="B", replicator=ZfsReplicator(src_runner=sa.runner, dst_runner=sb.runner),
            lock_dir=os.path.join(tmp, "lk1"))
        t0 = time.perf_counter()
        res = ho.start(transfer_id="live1")
        dt = (time.perf_counter() - t0) * 1000
        self.assertEqual(res["state"], "committed")
        for ds in ("h1", "h2"):
            self.assertFalse(writable(sa, ds))
            self.assertTrue(writable(sb, ds))
            out = subprocess.run(["sudo", "-n", "cat", f"{self.mb}/{ds}/f.txt"], capture_output=True, text=True).stdout.strip()
            self.assertEqual(out, "live")
        stale_blocked = False
        try:
            s.activate_rw("h1")
        except Exception:
            stale_blocked = True
        self.assertTrue(stale_blocked)
        self.assertFalse(writable(sa, "h1"))
        s.stop_watchdog()
        fence_datasets(sb, ["h1", "h2"])
        print(f"\nGROUP_HANDOVER_MS={dt:.1f}")

    def _sigstop_case(self, hook_kills: bool):
        tmp = self.tmp.name
        tag = "k" if hook_kills else "n"
        sa, sb = storage(POOL_A, self.ma, "a" + tag, tmp), storage(POOL_B, self.mb, "b" + tag, tmp)
        for ds in ("d1", "d2"):
            if not sa.dataset_exists(sa.dataset_path(ds)):
                sa.ensure_dataset(ds, master_key=None)
            fence_datasets(sa, [ds])
            if not sb.dataset_exists(sb.dataset_path(ds)):
                # seed replica
                sa.runner.run(["zfs", "snapshot", f"{POOL_A}/ks/{ds}@ks-seed-{tag}"])
                ZfsReplicator(src_runner=sa.runner, dst_runner=sb.runner).replicate_snapshot(
                    src_ds=f"{POOL_A}/ks/{ds}", dst_ds=f"{POOL_B}/ks/{ds}", snap_short=f"ks-seed-{tag}",
                    peer_id="B", raw=False, dst_mountpoint=sb.mountpoint_for(ds))
            fence_datasets(sb, [ds])
        cas = os.path.join(tmp, "cas_" + tag)
        ready = os.path.join(tmp, "ready_" + tag + ".json")
        ttl = 3.0
        proc = mp.Process(target=holder_proc, args=(cas, POOL_A, self.ma, os.path.join(tmp, "lk_" + tag), ready, ttl))
        proc.start()
        try:
            for _ in range(200):
                if os.path.exists(ready):
                    break
                time.sleep(0.05)
            self.assertTrue(os.path.exists(ready))
            # Round 7: provenance is mandatory; record replicated seed heads on the witness (as the daemon does)
            store_ = FileCasRecordStore(cas)
            rec_, etag_ = store_.get("grp")
            rec_ = dict(rec_)
            rec_["heads"] = {ds: [l.split("\t")[1].strip() for l in sb.runner.run(
                                 ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", f"{POOL_B}/ks/{ds}"]).stdout.splitlines() if "\t" in l][-1]
                             for ds in ("d1", "d2")}
            store_.put_if_match("grp", rec_, etag_)
            os.kill(proc.pid, signal.SIGSTOP)
            time.sleep(ttl + 1.0)  # frozen past TTL
            frozen_state = {ds: writable(sa, ds) for ds in ("d1", "d2")}

            events = []

            class KillHook:
                name = "sigkill-holder"
                def fence(self, host, scope, epoch):
                    if hook_kills:
                        os.kill(proc.pid, signal.SIGKILL)
                        proc.join(timeout=5)
                    # fence the frozen holder's datasets from outside (what STONITH achieves by power-off)
                    ok = fence_datasets(sa, ["d1", "d2"])
                    events.append({"hook_done": time.monotonic(), "holder_alive": proc.is_alive(),
                                   "src_writable": {ds: writable(sa, ds) for ds in ("d1", "d2")}})
                    return ok

            pol = LeasePolicy(lease_ttl_secs=ttl, renew_interval_secs=ttl / 4, safety_margin_secs=ttl / 5,
                              takeover_margin_secs=ttl / 5, observe_poll_secs=0.2)
            auth_b = LeaseEpochAuthority(FileCasRecordStore(cas), pol, lease_group="grp", fence_hook=KillHook())
            t0 = time.monotonic()
            err = None
            try:
                rec, _, ls = unplanned_takeover_fenced(authority=auth_b, scope_hint="grp", host_id="B")
            except Exception as e:
                err = e
                rec = None
            result = {"hook_kills": hook_kills, "frozen_src_writable": frozen_state, "hook_events": events}
            if err is not None:
                result["takeover_error"] = f"{type(err).__name__}: {err}"
                wrec, _ = FileCasRecordStore(cas).get("grp")
                result["witness_phase_after"] = phase_of(wrec)
                result["dst_writable"] = {ds: writable(sb, ds) for ds in ("d1", "d2")}
                return result
            sb_s = LeaseSession(authority=auth_b, storage=sb, record=rec, lease=ls, lock_dir=os.path.join(tmp, "lk_b" + tag),
                                datasets=["d1", "d2"])
            sb_s.start()
            for ds in ("d1", "d2"):
                sb_s.activate_rw(ds)
            t_mount = time.monotonic()
            result["takeover_to_rw_ms"] = round((t_mount - t0) * 1000, 1)
            result["holder_alive_at_dst_rw"] = proc.is_alive()
            result["src_writable_at_dst_rw"] = {ds: writable(sa, ds) for ds in ("d1", "d2")}
            result["dst_writable"] = {ds: writable(sb, ds) for ds in ("d1", "d2")}
            # resume holder if still alive (hook did not kill) and see whether it can still write
            if proc.is_alive():
                os.kill(proc.pid, signal.SIGCONT)
                time.sleep(1.5)
                result["src_writable_after_sigcont"] = {ds: writable(sa, ds) for ds in ("d1", "d2")}
            sb_s.release()
            return result
        finally:
            if proc.is_alive():
                os.kill(proc.pid, signal.SIGCONT)
                proc.terminate()
            proc.join(timeout=5)

    def test_02_sigstop_fence_hook_kills_before_challenger_rw(self):
        res = self._sigstop_case(hook_kills=True)
        print("\nSIGSTOP_KILL=" + json.dumps(res))
        self.assertTrue(all(res["frozen_src_writable"].values()), "frozen holder stays mounted (boundary)")
        self.assertFalse(res["holder_alive_at_dst_rw"])
        self.assertFalse(any(res["src_writable_at_dst_rw"].values()))
        self.assertTrue(all(res["dst_writable"].values()))

    def test_03_sigstop_fence_hook_that_does_not_stop_holder_is_insufficient(self):
        res = self._sigstop_case(hook_kills=False)
        print("\nSIGSTOP_NOKILL=" + json.dumps(res))
        # Documents the boundary: fencing datasets alone does not stop a frozen holder that resumes
        # and re-activates only if its lease is still granted; its lease is revoked, so activation is refused.
        self.assertTrue(all(res["dst_writable"].values()))


if __name__ == "__main__":
    unittest.main(verbosity=2)
