#!/usr/bin/env python3
"""Core PITR, local fencing and usage tests without mounts or network access."""
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import bot_ws_lib as ws
import pitr_lib as pitr
import r2_usage as usage
import s3_epoch


class TemporaryRegistry(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name


class RingTests(TemporaryRegistry):
    def setUp(self):
        super().setUp()
        self.objects = {}
        self.serial = 0
        s3 = mock.Mock()
        s3.get.side_effect = lambda key, byte_range=None: self.objects.get(key, (404, None, b""))
        s3.put.side_effect = self.put
        self.owner = mock.Mock()
        self.owner.get_owner.return_value = ({"epoch": 3, "owner": "a"}, "owner-tag")
        self.store = pitr.PitrStore(s3, "base", "vol", os.urandom(32).hex(), "a", self.owner)

    def put(self, key, body, if_match=None, if_none_match=None, **kwargs):
        if key == self.store.ring_key():
            if key in self.objects:
                self.assertTrue(if_match)
                if self.objects[key][1] != if_match:
                    return 412, None, b""
            else:
                self.assertEqual(if_none_match, "*")
        self.serial += 1
        self.objects[key] = 200, str(self.serial), body
        return 200, str(self.serial), b""

    def snapshot(self):
        Path(self.root, "note").write_text("baseline")
        self.store.snapshot(self.root, expected_epoch=3)
        ring, tag, warnings = self.store.read_ring()
        self.assertFalse(warnings)
        return ring, tag

    def test_termination_at_swap_restores_previous_live_directory(self):
        before, tag = self.snapshot()
        live = Path(self.root, "live")
        live.mkdir()
        (live / "note").write_text("current")
        rename = os.rename
        terminated = pitr.PromoteTerminatedError("after swap")

        def interrupt_after_swap(src, dst):
            rename(src, dst)
            if Path(src).name.startswith(".keelstate-partial-"):
                self.assertEqual((live / "note").read_text(), "baseline")
                raise terminated

        with mock.patch.object(os, "rename", side_effect=interrupt_after_swap), \
                self.assertRaises(pitr.PromoteTerminatedError) as caught:
            self.store.restore("txg:1", promote=True, target_dir=str(live), expected_epoch=3)
        self.assertIs(caught.exception, terminated)
        self.assertEqual((live / "note").read_text(), "current")
        self.assertEqual(list(Path(self.root).glob("live.*")), [])
        self.assertEqual(self.store.read_ring()[:2], (before, tag))

    def test_termination_before_cas_dispatch_removes_new_target(self):
        before, tag = self.snapshot()
        live = Path(self.root, "live")
        with mock.patch.object(self.store, "_put_ring_cas", side_effect=pitr.PromoteTerminatedError), \
                self.assertRaises(pitr.PromoteTerminatedError):
            self.store.restore("txg:1", promote=True, target_dir=str(live), expected_epoch=3)
        self.assertFalse(live.exists())
        self.assertEqual(self.store.read_ring()[:2], (before, tag))

    def test_termination_waiting_for_promote_lock_cleans_stage(self):
        self.snapshot()
        terminated = pitr.PromoteTerminatedError("before swap")
        with mock.patch.object(pitr, "bounded_lock", side_effect=terminated), \
                self.assertRaises(pitr.PromoteTerminatedError) as caught:
            self.store.restore("txg:1", promote=True, target_dir=os.path.join(self.root, "live"),
                               expected_epoch=3)
        self.assertIs(caught.exception, terminated)
        self.assertEqual(list(Path(self.root).glob(".keelstate-partial-*")), [])

    def test_freeze_fences_inflight_cas_and_preserves_committed_entries(self):
        before, tag = self.snapshot()
        token = self.store.prepare_ring_handover()["handover_id"]
        self.assertFalse(self.store.ensure_handover_freeze(token)["reacquired"])
        frozen, frozen_tag, _ = self.store.read_ring()
        self.assertNotEqual(tag, frozen_tag)
        with self.assertRaises(pitr.RingConflictError):
            self.store._put_ring_cas(dict(before), tag, before)
        with self.assertRaises(pitr.RingConflictError):
            self.store._put_ring_cas(dict(before), frozen_tag, frozen)
        with self.assertRaises(pitr.RingConflictError):
            self.store.snapshot(self.root, expected_epoch=3)
        with self.assertRaises(pitr.PitrError):
            self.store.fence_ring_after_handover(4, "wrong")
        self.store.fence_ring_after_handover(4, token)
        after, _, warnings = self.store.read_ring()
        self.assertFalse(warnings)
        self.assertEqual(after["entries"], before["entries"])
        self.assertEqual(after["generation"], before["generation"] + 2)
        self.assertEqual(after["owner_epoch"], 4)
        self.assertNotIn("handover_pending", after)
        with self.assertRaises(pitr.EpochFencedError):
            self.store.snapshot(self.root, expected_epoch=3)

    def test_recovery_abort_and_repeated_fence(self):
        self.assertFalse(self.store.prepare_ring_handover(only_if_exists=True)["prepared"])
        self.assertEqual(self.serial, 0)
        before, _ = self.snapshot()
        token = self.store.prepare_ring_handover()["handover_id"]
        self.assertFalse(self.store.abort_ring_handover("other")["aborted"])
        self.assertFalse(self.store.recover_abandoned_handover(60)["recovered"])
        self.assertTrue(self.store.recover_abandoned_handover(0)["recovered"])
        fresh = self.store.ensure_handover_freeze(token)
        self.assertTrue(fresh["reacquired"])
        self.assertTrue(self.store.abort_ring_handover(fresh["handover_id"])["aborted"])
        first = self.store.fence_ring_after_handover(3)
        second = self.store.fence_ring_after_handover(3)
        self.assertEqual(second["generation"], first["generation"] + 1)
        self.assertEqual(self.store.read_ring()[0]["entries"], before["entries"])

    def test_corrupt_ring_cannot_be_resigned_by_freeze(self):
        ring, tag = self.snapshot()
        ring["head_txg"] += 1
        self.objects[self.store.ring_key()] = 200, tag, json.dumps(ring).encode()
        with self.assertRaises(pitr.RingCorruptError):
            self.store.prepare_ring_handover()
        self.assertEqual(self.store.read_ring()[1], tag)


class FencingTests(TemporaryRegistry):
    def test_bounded_lock_and_non_reentrant_workspace(self):
        path = Path(self.root, "lock")
        with ws.bounded_lock(path, timeout=0):
            start = time.monotonic()
            with self.assertRaises(ws.LockTimeout), ws.bounded_lock(path, timeout=0.01):
                self.fail()
            self.assertLess(time.monotonic() - start, 1)
        for timeout in (-1, float("inf"), float("nan")):
            with self.assertRaises(ValueError), ws.bounded_lock(path, timeout=timeout):
                self.fail()
        with ws.history_lock(self.root, "vol", timeout=0):
            with ws.try_workspace_lock(self.root, "vol", timeout=0) as acquired:
                self.assertFalse(acquired)
            with ws.workspace_lock(self.root, "vol", mode="reconcile", timeout=0) as history:
                self.assertFalse(history)
                with self.assertRaises(ws.LockTimeout), ws.workspace_lock(
                        self.root, "vol", mode="fence", timeout=0):
                    self.fail()
        with mock.patch.object(ws, "bounded_lock", wraps=ws.bounded_lock) as lock:
            with ws.workspace_lock(self.root, "vol", timeout=0):
                self.assertEqual([Path(c.args[0]).suffix for c in lock.call_args_list],
                                 [".history", ".lock"])
        with self.assertRaises(ws.LockTimeout), ws.try_workspace_lock(self.root, "vol"):
            raise ws.LockTimeout("body")

    def test_state_reentrancy_and_watchdog_merge(self):
        path = Path(self.root, "state.json")
        base = {"epoch": 1, "srv_pid": 4, "srv_starttime": 7, "old": True}
        with ws.state_write_lock(path, timeout=0):
            ws.write_json_atomic(path, dict(base, watchdog=42))
            updated = dict(base, status="ready")
            del updated["old"]
            merged = ws.merge_state_json(path, base, updated)
        self.assertEqual(merged, dict(updated, watchdog=42))
        stale = ws.read_watchdog_state(path)
        ws.write_json_atomic(path, dict(merged, srv_starttime=8))
        self.assertFalse(ws.write_watchdog_state(path, stale))

    def test_exact_predecessor_and_strict_detach(self):
        pid = os.getpid()
        state = {"srv_pid": pid, "srv_starttime": ws.read_proc_starttime(pid)}
        with self.assertRaises(ws.RetirementUnconfirmed):
            ws.require_retired(state)
        with self.assertRaises(ws.RetirementUnconfirmed):
            ws.require_retired({"srv_pid": pid})
        state["srv_starttime"] += 1
        ws.require_retired(state)
        state["mnt"] = "/mnt/a b"
        row = "41 1 0:1 / /mnt/a\\040b rw - fuse.zerofs sock rw\n"
        for content in (row, "malformed\n"):
            with mock.patch("builtins.open", mock.mock_open(read_data=content)), \
                    self.assertRaises(ws.RetirementUnconfirmed):
                ws.require_retired(state)
        with mock.patch("builtins.open", side_effect=PermissionError), \
                self.assertRaises(ws.RetirementUnconfirmed):
            ws.require_retired(state)
        self.assertFalse(ws.mount_disconnected(self.root))

    def test_reset_requires_verified_destination_and_matching_generation(self):
        cfg = dict(registry_dir=self.root, bucket="bucket", prefix="base", s3_endpoint="https://example.org")
        binding = ws.WorkspaceBinding(cfg, "vol")
        root = Path(binding.directory)
        ws.write_json_atomic(root / "pitr-storage.json", binding.backend)
        ws.write_json_atomic(root / "pitr-reset-gen.json", {"generation": 1})
        migration = dict(generation=1, backend=binding.backend, verified=False, repair={"epoch": 7})
        path = root / "pitr-migration.json"
        ws.write_json_atomic(path, migration)
        with self.assertRaises(ws.StorageBindingError):
            binding.check()
        self.assertEqual(binding.check(allow_ring_repair=True), {"epoch": 7})
        ws.write_json_atomic(path, dict(migration, verified=True))
        binding.check()
        with self.assertRaises(ws.StorageBindingError):
            ws.WorkspaceBinding(dict(cfg, prefix="alien"), "vol").check()
        ws.write_json_atomic(path, dict(migration, verified=True, generation=2))
        with self.assertRaises(ws.StorageBindingError):
            binding.check()

    def test_epoch_floor_reuses_initial_owner(self):
        client = mock.Mock()
        client.request.return_value = (200, "etag", b"")
        store = s3_epoch.EpochStore(client, "base")
        rec, _ = store.promote_epoch("vol", "host", initial_owner=(None, None), min_new_epoch=8)
        self.assertEqual(rec["epoch"], 8)
        client.request.assert_called_once()
        self.assertEqual(client.request.call_args.kwargs["extra_headers"]["If-None-Match"], "*")


class UsageTests(TemporaryRegistry):
    def setUp(self):
        super().setUp()
        _, self.lock = usage._usage_paths(self.root)
        self.spill = Path(self.root, usage._SPILL_NAME)

    def test_s3_dispatch_survives_failed_spill_and_counts_successful_spill(self):
        client = s3_epoch.S3Client("https://example.org", "bucket", "access", "secret",
                                  usage_registry_dir=self.root, usage_dataset="vol")
        response = (200, "etag", b"")
        with mock.patch.object(client, "_request_once", return_value=response) as send, \
                mock.patch.object(sys, "stderr", new_callable=io.StringIO) as stderr, \
                ws.bounded_lock(self.lock, timeout=0):
            with mock.patch.object(usage, "_append_spill", side_effect=OSError("disk full")):
                self.assertEqual(client.request("GET", "note"), response)
            self.assertIn("disk full", stderr.getvalue())
            stderr.seek(0)
            stderr.truncate()
            self.assertEqual(client.request("PUT", "note"), response)
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(send.call_count, 2)
            self.assertTrue(self.spill.exists())
        counts = usage.get_month_usage(self.root, "vol")["dataset"]
        self.assertEqual((counts["class_a"], counts["put"]), (1, 1))

    def test_batch_timeout_and_replay_after_publication_before_unlink(self):
        with ws.bounded_lock(self.lock, timeout=0), usage.batch_ledger(self.root):
            for _ in range(3):
                usage.record_ops(self.root, "vol", {"class_a": 1})
            self.assertFalse(self.spill.exists())
            usage.flush_ledger(self.root)
            saved = self.spill.read_bytes()
            self.assertEqual(json.loads(saved)["deltas"], {"class_a": 3})
            self.assertEqual(usage.get_month_usage(self.root)["total"]["class_a"], 3)
        with usage.batch_ledger(self.root):
            usage.record_ops(self.root, "other", {"class_a": 2})
        self.assertFalse(self.spill.exists())
        Path(str(self.spill) + ".merging").write_bytes(saved)
        self.spill.write_bytes(saved)
        for _ in range(2):
            result = usage.get_month_usage(self.root, "vol")
            self.assertEqual(result["total"]["class_a"], 5)
            self.assertEqual(result["dataset"]["class_a"], 3)

    def test_torn_tail_kept_and_completed_once(self):
        with ws.bounded_lock(self.lock, timeout=0):
            usage.record_ops(self.root, "vol", {"class_b": 2})
            tail = json.dumps(dict(id="later", month=usage.current_month(), dataset="vol",
                                   deltas={"class_b": 4})).encode()
            original = self.spill.read_bytes() + tail
            self.spill.write_bytes(original)
            usage.record_ops(self.root, "vol", {"class_b": 1})
        for _ in range(2):
            self.assertEqual(usage.get_month_usage(self.root)["total"]["class_b"], 3)
            self.assertEqual(self.spill.read_bytes(), original)
        with self.spill.open("ab") as f:
            f.write(b"\n")
        self.assertEqual(usage.get_month_usage(self.root)["total"]["class_b"], 7)
        self.assertFalse(self.spill.exists())

    def test_prepaid_lists_require_exact_watchdog_prefix(self):
        counts = usage.record_startup_overhead(self.root, "vol", is_first_init=True)
        self.assertEqual(counts["dataset"]["list"], 10 + 256)
        path = Path(self.root, "workspaces", "vol", "state.json")
        pid = os.getpid()
        state = dict(epoch=1, status="mounted", workspace="vol", state_dir=self.root,
                     watchdog_pid=pid, watchdog_starttime=ws.read_proc_starttime(pid),
                     s3_bucket="bucket", s3_prefix="a/b", s3_url="s3://bucket/a/b/vol")
        ws.write_json_atomic(path, state)
        month = usage.current_month()
        sweep = usage.PrepaidStartupSweep(month)
        line = "list | a/b/vol/segments/01"
        self.assertFalse(sweep.credit(line))
        with mock.patch.object(sys, "argv", ["bot-ws", "_watchdog", str(path),
                                              "--startup-sweep-month", month]):
            for invalid in ("a/b/vol2", "a/b", "other/vol", "a/b/../vol"):
                self.assertFalse(sweep.credit(line.replace("a/b/vol", invalid)))
            self.assertTrue(sweep.credit(line))
            self.assertFalse(sweep.credit("list | segments/01"))
            self.assertTrue(sweep.credit("list | segments/ff"))
            self.assertFalse(sweep.credit("list | segments/02"))
            usage._watchdog_dataset_prefix.cache_clear()
            ws.write_json_atomic(path, dict(state, watchdog_starttime=0))
            self.assertIsNone(usage.sweep_shard(line))


if __name__ == "__main__":
    unittest.main()
