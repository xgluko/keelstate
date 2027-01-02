#!/usr/bin/env python3
"""Durability, integrity and compatibility tests for restore and history optimizations."""
import concurrent.futures
import copy
import datetime
import errno
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import tempfile
import threading
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "experiments"))
import _proc  # noqa: E402
_proc.install()
import pitr_lib as p  # noqa: E402
from test_pitr_performance import RecordingS3  # noqa: E402



def _open_fd_targets():
    """Targets of open descriptors, excluding the descriptor listdir itself uses."""
    targets = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            targets.append(os.readlink("/proc/self/fd/" + fd))
        except OSError:
            pass  # the descriptor used to read /proc/self/fd is already closed
    return targets

class RestoreHistoryPerformanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-restore-history-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.src = self.root / "src"
        self.src.mkdir()
        self.mock = RecordingS3()
        self.store = p.PitrStore(
            s3=p.MeteredS3(self.mock), base_prefix="test", dataset="ds",
            master_key="unit-test-master-key", host_id="host-a",
        )

    def small_files(self, count=80):
        for i in range(count):
            d = self.src / f"d{i % 3}" / "nested"
            d.mkdir(parents=True, exist_ok=True)
            f = d / f"f{i:03d}"
            f.write_bytes(b"" if i == 0 else f"content {i}".encode())
        os.chmod(self.src / "d1" / "nested" / "f001", 0o600)

    def save_ring(self, ring):
        ring["sha256"] = p.compute_canonical_sha256(ring)
        self.mock.request("PUT", self.store.ring_key(), p.canonical_json_bytes(ring, False))

    def history(self, count=70, distinct=True):
        if distinct:
            for i in range(count):
                (self.src / "marker").write_text(f"version {i}")
                self.store.snapshot(
                    str(self.src),
                    timestamp_override=p.format_rfc3339(
                        datetime.datetime(2026, 10, 1, tzinfo=datetime.timezone.utc)
                        + datetime.timedelta(days=i)
                    ),
                )
        else:
            (self.src / "marker").write_text("one")
            self.store.snapshot(str(self.src))
            ring = self.store.read_ring()[0]
            original = ring["entries"][0]
            entries = []
            for i in range(count):
                e = copy.deepcopy(original)
                e["txg"] = i + 1
                e["parent_txg"] = i
                e["timestamp"] = p.format_rfc3339(
                    datetime.datetime(2026, 10, 1, tzinfo=datetime.timezone.utc)
                    + datetime.timedelta(days=i)
                )
                e["sha256"] = p.compute_canonical_sha256(e)
                entries.append(e)
            ring["entries"] = entries
            ring["head_txg"] = count
            self.save_ring(ring)
        return self.store.read_ring()[0]

    def pack_gets(self):
        return [c[1] for c in self.mock.calls if c[0] == "GET" and c[1].endswith(".kpack")]

    def leftovers(self):
        return [x.name for x in self.root.iterdir() if x.name.startswith(".keelstate-partial-")]

    def test_every_file_is_synced_before_publication(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        dest = self.root / "out"
        real_fsync = os.fsync
        real_rename = os.rename
        synced = set()
        lock = threading.Lock()

        def tracking(fd):
            st = os.fstat(fd)
            result = real_fsync(fd)
            if stat.S_ISREG(st.st_mode):
                with lock:
                    synced.add((st.st_dev, st.st_ino))
            return result

        def rename(a, b):
            if Path(b) == dest:
                for f in Path(a).rglob("*"):
                    if f.is_file():
                        st = f.stat()
                        self.assertIn((st.st_dev, st.st_ino), synced, str(f))
            return real_rename(a, b)

        real_syncfs = p._syncfs_fd
        synced_fs = set()

        def tracking_syncfs(fd):
            result = real_syncfs(fd)
            # syncfs() flushes every dirty file of the filesystem (sync(2)).
            synced_fs.add(os.fstat(fd).st_dev)
            return result

        def rename_or_syncfs(a, b):
            if Path(b) == dest:
                for f in Path(a).rglob("*"):
                    if f.is_file():
                        st = f.stat()
                        if st.st_dev in synced_fs:
                            continue
                        self.assertIn((st.st_dev, st.st_ino), synced, str(f))
            return real_rename(a, b)

        with mock.patch.object(p.os, "fsync", side_effect=tracking),                 mock.patch.object(p, "_syncfs_fd", side_effect=tracking_syncfs),                 mock.patch.object(p.os, "rename", side_effect=rename_or_syncfs):
            self.store.restore("latest", to_dir=str(dest))
        for f in self.src.rglob("*"):
            if f.is_file():
                restored = dest / f.relative_to(self.src)
                self.assertEqual(restored.read_bytes(), f.read_bytes())
                self.assertEqual(stat.S_IMODE(restored.stat().st_mode), stat.S_IMODE(f.stat().st_mode))
        self.assertFalse(self.leftovers())

    def test_background_sync_failure_does_not_publish(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        real = os.fsync
        proc = os.path.isdir("/proc/self/fd")
        before = len(_open_fd_targets()) if proc else None
        interpreter = {os.path.realpath(x) for x in (sys.executable, getattr(sys, "_base_executable", None)) if x}
        before_targets = _open_fd_targets() if proc else []

        def fail(fd):
            if stat.S_ISREG(os.fstat(fd).st_mode) and threading.current_thread().name.startswith("keelstate-sync"):
                raise OSError(errno.EIO, "injected writeback failure")
            return real(fd)

        dest = self.root / "out"
        with mock.patch.object(p.os, "fsync", side_effect=fail),                 mock.patch.object(p, "_syncfs_reports_errors", return_value=False):
            with self.assertRaises(OSError) as cm:
                self.store.restore("latest", to_dir=str(dest))
        self.assertEqual(cm.exception.errno, errno.EIO)
        self.assertFalse(dest.exists())
        self.assertFalse(self.leftovers())

        calls = []
        real_syncfs_fd = p._syncfs_fd

        def fail_syncfs(fd):
            calls.append(fd)
            if len(calls) > 1:  # the first call probes availability before writing
                raise OSError(errno.EIO, "injected writeback failure")
            return real_syncfs_fd(fd)

        dest = self.root / "out-syncfs"
        with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True),                 mock.patch.object(p, "_syncfs_fd", side_effect=fail_syncfs):
            with self.assertRaises(OSError) as cm:
                self.store.restore("latest", to_dir=str(dest))
        self.assertEqual(cm.exception.errno, errno.EIO)
        self.assertFalse(dest.exists())
        self.assertFalse(self.leftovers())
        self.assertFalse([t for t in threading.enumerate() if t.name.startswith("keelstate-sync")])
        if before is not None:
            # Python 3.14 lazily keeps one descriptor on its own executable
            # (seen on the first sqlite3 connection); that is not a leak.
            after = [t for t in _open_fd_targets()
                     if not (t not in before_targets and os.path.realpath(t) in interpreter)]
            self.assertLessEqual(len(after), before)

    def test_sync_fallbacks_preserve_durability(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        real_dup = os.dup

        def no_dup(fd):
            raise OSError(errno.EMFILE, "too many files")

        cases = [
            mock.patch.object(p.os, "dup", side_effect=no_dup),
            mock.patch.object(concurrent.futures.ThreadPoolExecutor, "submit",
                              side_effect=RuntimeError("no threads")),
        ]
        for i, patcher in enumerate(cases):
            dest = self.root / f"out-{i}"
            with patcher:
                self.store.restore("latest", to_dir=str(dest))
            self.assertEqual((dest / "d2/nested/f002").read_bytes(), b"content 2")
        self.assertFalse(self.leftovers())
        self.assertFalse([t for t in threading.enumerate() if t.name.startswith("keelstate-sync")])

    def test_large_history_checksums_and_corruption(self):
        ring = self.history(70, distinct=False)
        entries = ring["entries"]
        entries[1]["aaa"] = 'quote " comma, and \\ backslash \u0436'
        entries[2]["zzz"] = {"sha256": entries[2]["sha256"]}
        entries[3] = {k: v for k, v in entries[3].items() if k >= "sha256"}
        entries[4]["unicode"] = "\u0442\u0435\u0441\u0442"
        for i in (1, 2, 4):
            entries[i]["sha256"] = p.compute_canonical_sha256(entries[i])
        entries[3].pop("sha256", None)
        entries[3]["sha256"] = p.compute_canonical_sha256(entries[3])
        entries[5]["tier"] = "cold"  # corrupt entry
        self.save_ring(ring)

        ring = self.store.read_ring()[0]
        combined = p._combined_ring_verification(ring)
        self.assertIsNotNone(combined)
        self.assertEqual(combined[0], p.verify_canonical_sha256(ring))
        valid, warnings = p.PitrStore._sorted_verified_entries(combined)
        self.assertEqual((valid, warnings), self.store._valid_entries(ring))
        listed = self.store.list_history()
        self.assertEqual(listed["entries"], valid)
        self.assertEqual(listed["warnings"], warnings)
        self.assertEqual(len(listed["entries"]), 69)
        with self.assertRaises(p.GCAbortError):
            self.store.prune(keep_hot="0s")
        with self.assertRaises(p.RingCorruptError):
            self.store.snapshot(str(self.src))

        entries = ring["entries"]
        entries[5]["tier"] = entries[6]["tier"]
        entries[5]["sha256"] = p.compute_canonical_sha256(entries[5])
        self.save_ring(ring)
        obj = self.mock.objects[self.store.ring_key()]
        bad = json.loads(obj["data"])
        bad["updated_at"] = "changed"
        obj["data"] = json.dumps(bad).encode()
        self.assertIn("ring.json envelope sha256 mismatch", self.store.list_history()["warnings"])

        # Legacy formatting remains readable because checksums cover canonical JSON.
        self.save_ring(ring)
        obj = self.mock.objects[self.store.ring_key()]
        obj["data"] = json.dumps(ring, indent=2).encode()
        self.assertEqual(self.store.list_history()["warnings"], [])

        legacy = copy.deepcopy(ring)
        legacy["entries"][0]["sha256"] = "x"
        self.save_ring(legacy)
        self.assertIsNone(p._combined_ring_verification(self.store.read_ring()[0]))
        self.assertEqual(len(self.store.list_history()["entries"]), 69)

    def test_prune_reuses_manifests_and_preserves_retained_data(self):
        ring = self.history(8)
        self.mock.calls.clear()
        result = self.store.prune(keep_hot="0s", keep_daily=4, keep_weekly=0, grace_secs=0)
        kept = result["retained_txgs"]
        self.assertEqual(len(self.pack_gets()), len(kept))
        for txg in kept:
            self.assertTrue(self.store.restore(f"txg:{txg}", verify_only=True)["verified"])
        live = set()
        for e in self.store.read_ring()[0]["entries"]:
            m = self.store.fetch_manifest(e)
            live.add(e["cas_root"]["pack_key"])
            live.update(m["referenced_packs"])
        self.assertTrue(live.isdisjoint(result["deleted_packs"]))
        for key in live:
            self.assertIn(key, self.mock.objects)

        self.mock.calls.clear()
        self.store.prune(keep_hot="100000h", grace_secs=0)
        self.assertEqual(len(self.pack_gets()), len(kept))

    def test_prune_duplicate_references(self):
        self.history(10, distinct=False)
        self.mock.calls.clear()
        r = self.store.prune(keep_hot="100000h", grace_secs=0)
        self.assertEqual(len(self.pack_gets()), 1)
        self.assertEqual(r["deleted_packs"], [])

    def test_prune_refetches_missing_or_changed_pack_and_aborts(self):
        for mode in ("missing", "corrupt"):
            with self.subTest(mode=mode):
                # Reset the in-memory storage for an independent dataset history.
                self.mock.objects.clear()
                self.history(6)
                ring = self.store.read_ring()[0]
                head_pack = ring["entries"][-1]["cas_root"]["pack_key"]
                original_list = self.store.s3.list_objects_meta
                changed = [False]

                def listing(prefix):
                    if prefix == self.store.packs_prefix() and not changed[0]:
                        changed[0] = True
                        if mode == "missing":
                            self.mock.objects.pop(head_pack)
                        else:
                            obj = self.mock.objects[head_pack]
                            data = bytearray(obj["data"])
                            cr = ring["entries"][-1]["cas_root"]
                            data[cr["manifest_offset"] + p.NONCE_SIZE] ^= 1
                            self.mock.request("PUT", head_pack, bytes(data))
                    return original_list(prefix)

                self.mock.calls.clear()
                with mock.patch.object(self.store.s3, "list_objects_meta", side_effect=listing):
                    with self.assertRaises(p.GCAbortError):
                        self.store.prune(keep_hot="0s", keep_daily=2, keep_weekly=0, grace_secs=0)
                deletes = [c for c in self.mock.calls if c[0] == "DELETE" and c[1].endswith(".kpack")]
                self.assertEqual(deletes, [])

    def test_prune_reads_concurrently_committed_snapshot(self):
        self.history(6)
        original_list = self.store.s3.list_objects_meta
        added = []

        def listing(prefix):
            if prefix == self.store.packs_prefix() and not added:
                other = p.PitrStore(
                    s3=p.MeteredS3(self.mock), base_prefix="test", dataset="ds",
                    master_key="unit-test-master-key", host_id="host-a",
                )
                (self.src / "marker").write_text("concurrent")
                added.append(other.snapshot(str(self.src))["uberblock"])
            return original_list(prefix)

        with mock.patch.object(self.store.s3, "list_objects_meta", side_effect=listing):
            r = self.store.prune(keep_hot="0s", keep_daily=2, keep_weekly=0, grace_secs=0)
        txg = added[0]["txg"]
        self.assertIn(txg, r["retained_txgs"])
        self.assertTrue(self.store.restore(f"txg:{txg}", verify_only=True)["verified"])

    def test_single_pass_sqlite_detection(self):
        for name, wal in (("a.db", True), ("b.db", False)):
            c = sqlite3.connect(self.src / name)
            try:
                if wal:
                    c.execute("PRAGMA journal_mode=WAL")
                    c.execute("PRAGMA wal_autocheckpoint=0")
                c.execute("create table t(v text)")
                c.execute("insert into t values (?)", (name,))
                c.commit()
                (self.src / "orphan-wal").write_bytes(b"ordinary file")
                (self.src / "empty").write_bytes(b"")
            finally:
                if not wal:
                    c.close()
            if wal:
                wal_conn = c
        try:
            (self.src / "a.db-wal").touch(exist_ok=True) if not (self.src / "a.db-wal").exists() else None
            for fuse in (False, True):
                if fuse:
                    for i in range(128):
                        (self.src / f"z{i:03d}").write_bytes(b"z")
                with mock.patch.object(p, "_source_is_fuse", return_value=fuse):
                    result = self.store.snapshot(str(self.src), full=True)
                files = {f["path"]: f for f in self.store.fetch_manifest(result["uberblock"])["files"]}
                self.assertTrue(files["a.db"]["sqlite"])
                self.assertTrue(files["b.db"]["sqlite"])
                self.assertNotIn("a.db-wal", files)
                self.assertNotIn("a.db-shm", files)
                self.assertIn("orphan-wal", files)
                self.assertEqual(files["empty"]["size"], 0)
        finally:
            wal_conn.close()

    def test_parallel_restore_spans_packs_and_rejects_corruption(self):
        blocks = [hashlib.sha256(str(i).encode()).digest() * 2048 for i in range(80)]
        (self.src / "a").write_bytes(b"".join(blocks[:40]))
        self.store.snapshot(str(self.src))
        (self.src / "b").write_bytes(b"".join(blocks[40:] + blocks[:2]))
        result = self.store.snapshot(str(self.src))
        dest = self.root / "out"
        self.mock.calls.clear()
        self.store.restore("latest", to_dir=str(dest))
        self.assertEqual(len(self.pack_gets()), 2)
        for name in ("a", "b"):
            self.assertEqual((dest / name).read_bytes(), (self.src / name).read_bytes())

        m = self.store.fetch_manifest(result["uberblock"])
        chunk = m["files"][1]["chunks"][10]
        key = m["referenced_packs"][chunk[1]]
        data = bytearray(self.mock.objects[key]["data"])
        data[chunk[2] + p.CHUNK_HDR_SIZE + p.NONCE_SIZE] ^= 1
        self.mock.objects[key]["data"] = bytes(data)
        for action in (
            lambda: self.store.restore("latest", to_dir=str(self.root / "bad")),
            lambda: self.store.restore("latest", verify_only=True),
            lambda: self.store.show_snapshot("latest", verify_chunks=True),
        ):
            with self.assertRaises(p.VerificationError):
                action()
        self.assertFalse((self.root / "bad").exists())
        self.assertFalse(self.leftovers())
        self.assertFalse([t for t in threading.enumerate() if t.name.startswith(("keelstate-sync", "keelstate-decode"))])


if __name__ == "__main__":
    unittest.main()
