#!/usr/bin/env python3
"""Regression tests for ZFS replication, restore recovery and retention (in-memory fakes only)."""
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import zfs_gate_hermetic  # noqa: F401
from test_zfs_backend_unit import FakeZfsRunner, make_fake_pipe

from backends import (BackendIOError, BackendOpError, LocalZfsEpochAuthority, ZfsPitrBackend,
                      ZfsReplicator, ZfsStorageBackend)
from backends.zfs import _safe_restore_tree
from backends.zfs_daemon import ZfsReplicationDaemon


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-zfsrepl-audit-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.src = FakeZfsRunner(pool="ks_a")
        self.dst = FakeZfsRunner(pool="ks_b")
        self.auth = LocalZfsEpochAuthority(os.path.join(self.tmp, "reg"))
        self.storage = ZfsStorageBackend(
            runner=self.src, epoch_authority=self.auth, pool="ks_a", parent_dataset="bots",
            mount_root=os.path.join(self.tmp, "mnt"), zfs_cfg={"encryption": {"enabled": False}})
        self.ds = self.storage.dataset_path("bot")
        self.dd = "ks_b/bot"
        self.storage.ensure_dataset("bot", None)
        self.pipe, self.calls = make_fake_pipe(self.src, self.dst)
        self.repl = ZfsReplicator(src_runner=self.src, dst_runner=self.dst, pipe_fn=self.pipe)

    def snap(self, short):
        self.src.run(["zfs", "snapshot", f"{self.ds}@{short}"])
        return short

    def rep(self, short, **kw):
        return self.repl.replicate_snapshot(src_ds=self.ds, dst_ds=self.dd, snap_short=short,
                                            peer_id="peer", raw=False, **kw)

    def bookmarks(self):
        return {k: v["guid"] for k, v in self.src.bookmarks.items()}

    def holds(self):
        return {k: v for k, v in self.src.holds.items() if v}

    def pitr(self):
        rec, _ = self.auth.promote_epoch("bot", "host")
        self.storage.promote_mount("bot", "host", rec["epoch"], rec["promote_id"], None)
        return ZfsPitrBackend(runner=self.src, storage=self.storage, epoch_authority=self.auth,
                              dataset="bot", host_id="host")


class TestReplication(Base):
    def test_resume_older_partial_then_send_requested_newer_snapshot(self):
        a = self.snap("a")
        with self.assertRaises(BackendIOError):
            self.rep(a, max_bytes=10)
        b = self.snap("b")
        res = self.rep(b)
        self.assertTrue(res["ok"])
        self.assertIn(f"{self.dd}@a", self.dst.snapshots)
        self.assertIn(f"{self.dd}@b", self.dst.snapshots)
        self.assertEqual(self.calls[-1][0], ["zfs", "send", "-i", f"{self.ds}@a", f"{self.ds}@b"])
        self.assertEqual(list(self.bookmarks().values()), [self.src.snapshots[f"{self.ds}@b"]["guid"]])
        self.assertEqual(self.holds(), {})

    def test_interrupted_send_keeps_snapshot_for_resume_retry(self):
        a = self.snap("a")
        with self.assertRaises(BackendIOError):
            self.rep(a, max_bytes=10)
        self.assertIn("ks:repl:peer", self.src.holds.get(f"{self.ds}@{a}", set()))
        self.rep(a)
        self.assertEqual(self.holds(), {})

    def test_completed_transfer_before_failure_releases_hold_on_retry(self):
        a = self.snap("a")
        original = self.pipe

        def completed_then_failed(*args, **kw):
            original(*args, **kw)
            raise BackendIOError("connection lost after receive completed")

        self.repl.pipe_fn = completed_then_failed
        with self.assertRaises(BackendIOError):
            self.rep(a)
        self.repl.pipe_fn = original
        self.assertEqual(self.rep(a)["mode"], "already_present")
        self.assertEqual(self.holds(), {})

    def test_retry_cleans_only_superseded_bookmarks(self):
        a, b = self.snap("a"), self.snap("b")
        self.rep(a)
        self.src.fail_hook = lambda c: (1, "", "transient") if c[:2] == ["zfs", "destroy"] and "#" in c[-1] else None
        self.rep(b)
        self.src.fail_hook = None
        self.assertEqual(len(self.bookmarks()), 2)
        self.rep(b)
        self.assertEqual(list(self.bookmarks().values()), [self.src.snapshots[f"{self.ds}@b"]["guid"]])

    def test_already_present_older_snapshot_does_not_rewind_bookmark(self):
        a, b, c = self.snap("a"), self.snap("b"), self.snap("c")
        self.rep(a)
        self.rep(b)
        self.assertEqual(self.rep(a)["mode"], "already_present")
        self.assertEqual(list(self.bookmarks().values()), [self.src.snapshots[f"{self.ds}@b"]["guid"]])
        self.rep(c)
        self.assertEqual(self.calls[-1][0][-3:], ["-i", f"{self.ds}#ks-repl-peer-g2", f"{self.ds}@c"])

    def test_metadata_read_failures_are_not_treated_as_empty(self):
        a, b = self.snap("a"), self.snap("b")
        self.rep(a)
        before = len(self.calls)
        self.src.fail_hook = lambda c: (1, "", "permission denied") if c[:2] == ["zfs", "list"] and "bookmark" in c else None
        with self.assertRaises(BackendOpError):
            self.rep(b)
        self.src.fail_hook = None
        self.dst.fail_hook = lambda c: (1, "", "permission denied") if "receive_resume_token" in c else None
        with self.assertRaises(BackendOpError):
            self.rep(b)
        self.assertEqual(len(self.calls), before)
        self.assertEqual(self.holds(), {})


    def test_interrupted_older_snapshot_hold_released_after_newer_target(self):
        run = self.src.run
        from backends import ZfsCmdResult
        def wrapped(cmd, **kw):
            argv = list(cmd)
            if argv[:2] == ["zfs", "list"] and "name,guid,userrefs" in argv:
                lines = [f"{n}\t{v['guid']}\t{len(self.src.holds.get(n, set()))}"
                         for n, v in self.src.snapshots.items() if n.startswith(argv[-1] + "@")]
                return ZfsCmdResult(returncode=0, stdout="\n".join(lines), stderr="")
            return run(cmd, **kw)
        self.src.run = wrapped
        a = self.snap("a")
        with self.assertRaises(BackendIOError):
            self.rep(a, max_bytes=10)
        self.src.holds[f"{self.ds}@a"].add("user:pin")
        b = self.snap("b")
        self.rep(b)
        self.assertEqual(self.holds(), {f"{self.ds}@a": {"user:pin"}})

    def test_failed_transfer_without_partial_receive_releases_hold(self):
        a = self.snap("a")
        def fail(*args, **kw):
            raise BackendIOError("offline")
        self.repl.pipe_fn = fail
        with self.assertRaises(BackendIOError):
            self.rep(a)
        self.assertEqual(self.holds(), {})

    def test_completed_transfer_before_failure_retains_and_releases_hold(self):
        a = self.snap("a")
        self.src.run(["zfs", "hold", "ks:repl:peer", f"{self.ds}@{a}"])
        self.rep(a)
        self.src.run(["zfs", "hold", "ks:repl:peer", f"{self.ds}@{a}"])
        self.rep(a)
        self.assertEqual(self.holds(), {})


class TestDaemon(Base):
    def daemon(self):
        return ZfsReplicationDaemon(dataset="bot", src_storage=self.storage, dst_ds=self.dd,
                                    peer_id="peer", replicator=self.repl)

    def source_repl_snaps(self):
        return [s for s in self.src.snapshots if s.startswith(self.ds + "@ks-repl-")]

    def test_repeated_failures_reuse_pending_snapshot(self):
        d = self.daemon()
        def fail(*a, **kw):
            raise BackendIOError("offline")
        self.repl.pipe_fn = fail
        for _ in range(4):
            with self.assertRaises(BackendIOError):
                d.run_once()
        self.assertEqual(len(self.source_repl_snaps()), 1)
        self.repl.pipe_fn = self.pipe
        self.assertTrue(d.run_once()["ok"])
        self.assertTrue(d.run_once()["ok"])

    def test_unknown_encryption_does_not_send_plaintext(self):
        self.src.datasets[self.ds]["encryption"] = ""
        with self.assertRaises(BackendIOError):
            self.daemon().run_once()
        self.assertEqual(self.calls, [])


class TestRestoreAndRetention(Base):
    def test_failed_recovery_listing_does_not_create_empty_dataset(self):
        old = f"{self.ds}-prerestore-12345678"
        self.src.run(["zfs", "rename", self.ds, old])
        guid = self.src.datasets[old]["guid"]
        self.src.fail_hook = lambda c: (1, "", "permission denied") if c[:2] == ["zfs", "list"] and "-r" in c else None
        with self.assertRaises(BackendOpError):
            self.storage.ensure_dataset("bot", None)
        self.assertNotIn(self.ds, self.src.datasets)
        self.src.fail_hook = None
        self.storage.ensure_dataset("bot", None)
        self.assertEqual(self.src.datasets[self.ds]["guid"], guid)

    def test_failed_rollback_does_not_make_replacement_writable_or_remount(self):
        p = self.pitr()
        s = p.snapshot()
        def hook(c):
            if c[:2] == ["zfs", "mount"] and c[-1] == self.ds:
                return (1, "", "mount failed")
            if c[:2] == ["zfs", "destroy"] and c[-1] == self.ds:
                return (1, "", "busy")
            if c[:2] == ["zfs", "rename"] and c[-1] == self.ds:
                return (1, "", "dataset exists")
            return None
        self.src.fail_hook = hook
        start = len(self.src.history)
        with self.assertRaises(BackendOpError):
            p.restore(s["short_name"], promote=True)
        later = [c for c, _ in self.src.history[start:]]
        rename_idx = next(i for i, c in enumerate(later) if c[:2] == ["zfs", "rename"] and c[-1] == self.ds)
        self.assertEqual(later[rename_idx + 1:], [])

    def test_restore_rollback_preserves_original_readonly_state(self):
        p = self.pitr()
        s = p.snapshot()
        self.src.datasets[self.ds].update(readonly="on", mounted="no")
        self.src.fail_hook = lambda c: (1, "", "clone failed") if c[:2] == ["zfs", "clone"] else None
        with self.assertRaises(BackendOpError):
            p.restore(s["short_name"], promote=True)
        self.assertEqual(self.src.datasets[self.ds]["readonly"], "on")
        self.assertEqual(self.src.datasets[self.ds]["mounted"], "no")

    def test_clone_timeout_after_creation_cleans_up(self):
        p = self.pitr()
        s = p.snapshot()
        run = self.src.run
        def wrapped(cmd, **kw):
            argv = list(cmd)
            if argv == ["zfs", "get", "-Hp", "-o", "value", "origin", argv[-1]] and "-restore-" in argv[-1]:
                from backends import ZfsCmdResult
                return ZfsCmdResult(returncode=0, stdout=self.src.datasets[argv[-1]]["_origin_snap"] + "\n", stderr="")
            r = run(cmd, **kw)
            if argv[:2] == ["zfs", "clone"]:
                raise BackendIOError("timed out after clone")
            return r
        self.src.run = wrapped
        with self.assertRaises(BackendIOError):
            p.restore(s["short_name"], to_dir=os.path.join(self.tmp, "out"))
        self.src.run = run
        self.assertEqual([d for d in self.src.datasets if d.startswith(self.ds + "-restore-")], [])

    def test_unmount_failure_does_not_delete_mounted_restore_output(self):
        p = self.pitr()
        s = p.snapshot()
        made = []
        real_mkdtemp = tempfile.mkdtemp
        def mk(*a, **kw):
            d = real_mkdtemp(*a, **kw)
            made.append(d)
            return d
        def hook(c):
            if c[:2] in (["zfs", "unmount"], ["zfs", "destroy"]) and "-restore-" in c[-1]:
                return (1, "", "busy")
            return None
        self.src.fail_hook = hook
        with mock.patch("backends.zfs.tempfile.mkdtemp", side_effect=mk):
            with self.assertRaises(BackendOpError):
                p.restore(s["short_name"], to_dir=os.path.join(self.tmp, "out"))
        self.assertTrue(os.path.isdir(made[0]))
        shutil.rmtree(made[0], ignore_errors=True)

    def add_old(self, short, days, **extra):
        name = f"{self.ds}@{short}"
        self.src.snapshots[name] = {"name": name, "creation": str(int(time.time()) - days * 86400),
                                   "used": "0", "referenced": "0", "guid": self.src._next_guid(),
                                   "clones": "-", **extra}
        return name

    def test_prune_preserves_snapshot_when_holds_cannot_be_read(self):
        p = self.pitr()
        old = self.add_old("ks-pitr-hot-e1-g1-20260101T000000Z", 30)
        self.add_old("ks-pitr-hot-e1-g2-20260102T000000Z", 20)
        self.src.fail_hook = lambda c: (1, "", "permission denied") if c[:2] == ["zfs", "holds"] and c[-1] == old else None
        res = p.prune(keep_hot="1h", keep_daily=0, keep_weekly=0)
        self.assertIn(old, self.src.snapshots)
        self.assertIn(old, res["held_skipped"])

    def test_prune_keeps_physically_latest_managed_snapshot(self):
        p = self.pitr()
        earlier = self.add_old("ks-pitr-hot-e1-g1-20260102T000000Z", 10)
        later = self.add_old("ks-pitr-hot-e1-g2-20260101T000000Z", 9,
                             **{"org.keelstate:src_timestamp": "2025-01-01T00:00:00Z"})
        p.prune(keep_hot="1h", keep_daily=0, keep_weekly=0)
        self.assertIn(later, self.src.snapshots)
        self.assertIn(earlier, self.src.snapshots)

    def test_prune_rejects_negative_retention_before_pinning(self):
        p = self.pitr()
        s = self.add_old("ks-pitr-hot-e1-g1-20260101T000000Z", 30)
        for kw in ({"keep_daily": -1}, {"keep_weekly": -2}, {"keep_hot": -1}):
            with self.subTest(kw=kw), self.assertRaises(Exception):
                p.prune(pin_selector=s, **kw)
        self.assertEqual(self.holds(), {})
        self.assertIn(s, self.src.snapshots)

    def test_interrupted_copy_preserves_existing_destination_file(self):
        src = Path(self.tmp, "copy-src")
        dst = Path(self.tmp, "copy-dst")
        src.mkdir(); dst.mkdir()
        (src / "f").write_bytes(b"snapshot contents")
        (dst / "f").write_bytes(b"previous contents")
        real = os.read
        count = [0]
        def flaky(fd, n):
            count[0] += 1
            if count[0] > 1:
                raise OSError("read failed")
            return real(fd, 4)
        with mock.patch("backends.zfs.os.read", side_effect=flaky):
            with self.assertRaises(OSError):
                _safe_restore_tree(src, dst)
        self.assertEqual((dst / "f").read_bytes(), b"previous contents")
        self.assertEqual(sorted(os.listdir(dst)), ["f"])
        _safe_restore_tree(src, dst)
        self.assertEqual((dst / "f").read_bytes(), b"snapshot contents")


if __name__ == "__main__":
    unittest.main()
