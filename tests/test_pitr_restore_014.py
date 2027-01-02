#!/usr/bin/env python3
"""Restore/verify follow-ups: syncfs-based staging sync and pipelined chunk decoding."""
import errno
import hashlib
import io
import os
from pathlib import Path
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


class RestoreFollowupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-restore-014-")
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
            d = self.src / f"d{i % 4}" / "nested"
            d.mkdir(parents=True, exist_ok=True)
            (d / f"f{i:03d}").write_bytes(b"" if i == 0 else f"content {i}".encode() * (1 + i % 5))
        os.chmod(self.src / "d1" / "nested" / "f001", 0o600)
        os.utime(self.src / "d2" / "nested" / "f002", ns=(1_600_000_000_000_000_000,) * 2)

    def multi_window_files(self):
        # More than two decode windows (64 chunks each) with repeats across windows.
        blocks = [hashlib.sha256(f"b{i}".encode()).digest() * 2048 for i in range(150)]
        (self.src / "a.bin").write_bytes(b"".join(blocks[:75]))
        (self.src / "b.bin").write_bytes(b"".join(blocks[75:] + blocks[:20]))
        (self.src / "c.bin").write_bytes(b"".join(reversed(blocks[30:120])))
        for i in range(40):
            (self.src / f"s{i:02d}").write_bytes(f"small {i}".encode())

    def assert_same_tree(self, dest):
        for f in self.src.rglob("*"):
            other = dest / f.relative_to(self.src)
            if f.is_file():
                self.assertEqual(other.read_bytes(), f.read_bytes(), str(f))
                self.assertEqual(stat.S_IMODE(other.stat().st_mode), stat.S_IMODE(f.stat().st_mode), str(f))
                self.assertEqual(other.stat().st_mtime_ns, f.stat().st_mtime_ns, str(f))
            else:
                self.assertTrue(other.is_dir(), str(f))

    def leftovers(self):
        return [x.name for x in self.root.iterdir() if x.name.startswith(".keelstate-partial-")]

    def no_workers(self):
        self.assertFalse([t for t in threading.enumerate()
                          if t.name.startswith(("keelstate-sync", "keelstate-decode"))])

    def test_syncfs_restore_matches_per_file_fsync_restore(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True):
            self.store.restore("latest", to_dir=str(self.root / "syncfs"))
        with mock.patch.object(p, "_syncfs_reports_errors", return_value=False):
            self.store.restore("latest", to_dir=str(self.root / "fsync"))
        self.assert_same_tree(self.root / "syncfs")
        self.assert_same_tree(self.root / "fsync")
        self.assertFalse(self.leftovers())
        self.no_workers()

    def test_syncfs_runs_once_before_publication(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        dest = self.root / "out"
        events = []
        real_syncfs, real_rename, real_open = p._syncfs_fd, os.rename, os.open

        def syncfs(fd):
            events.append("syncfs")
            return real_syncfs(fd)

        def opener(path, *a, **k):
            if ".keelstate-partial-" in str(path):
                events.append("open-stage")
            return real_open(path, *a, **k)

        def rename(a, b):
            if Path(b) == dest:
                events.append("rename")
            return real_rename(a, b)

        with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True), \
                mock.patch.object(p, "_syncfs_fd", side_effect=syncfs), \
                mock.patch.object(p.os, "open", side_effect=opener), \
                mock.patch.object(p.os, "rename", side_effect=rename):
            self.store.restore("latest", to_dir=str(dest))
        # Descriptor opened and probed before writing, final flush before publication.
        # Descriptor opened and probed before writing, final flush before publication.
        self.assertEqual(events[:2], ["open-stage", "syncfs"])
        self.assertEqual(events[-1], "rename")
        self.assertLess(max(i for i, e in enumerate(events) if e == "syncfs"), len(events) - 1)
        self.assertEqual(events.count("syncfs"), 2)

    def test_syncfs_unavailable_falls_back_to_fsync_of_every_file(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        for err in (errno.ENOSYS, errno.EPERM):
            dest = self.root / f"out-{err}"
            synced = set()
            real_fsync, real_rename = os.fsync, os.rename

            def unavailable(fd, err=err):
                raise OSError(err, "syncfs unavailable")

            def tracking(fd):
                st = os.fstat(fd)
                if stat.S_ISREG(st.st_mode):
                    synced.add((st.st_dev, st.st_ino))
                return real_fsync(fd)

            def rename(a, b):
                if Path(b) == dest:
                    for f in Path(a).rglob("*"):
                        if f.is_file():
                            st = f.stat()
                            self.assertIn((st.st_dev, st.st_ino), synced, str(f))
                return real_rename(a, b)

            with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True), \
                    mock.patch.object(p, "_syncfs_fd", side_effect=unavailable), \
                    mock.patch.object(p.os, "fsync", side_effect=tracking), \
                    mock.patch.object(p.os, "rename", side_effect=rename):
                self.store.restore("latest", to_dir=str(dest))
            self.assert_same_tree(dest)
        self.assertFalse(self.leftovers())

    def test_syncfs_writeback_error_does_not_publish(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        dest = self.root / "out"

        calls = []
        real = p._syncfs_fd

        def fail(fd):
            calls.append(fd)
            if len(calls) > 1:  # the first call probes availability before writing
                raise OSError(errno.EIO, "injected writeback failure")
            return real(fd)

        before = len(os.listdir("/proc/self/fd")) if os.path.isdir("/proc/self/fd") else None
        with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True), \
                mock.patch.object(p, "_syncfs_fd", side_effect=fail):
            with self.assertRaises(OSError):
                self.store.restore("latest", to_dir=str(dest))
        self.assertEqual(len(calls), 2)
        self.assertFalse(dest.exists())
        self.assertFalse(self.leftovers())
        if before is not None:
            self.assertLessEqual(len(os.listdir("/proc/self/fd")), before)

    def test_syncfs_descriptor_is_opened_before_files_are_written(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        order = []
        real_open_syncfs, real_open = p._open_syncfs_fd, open

        def open_syncfs(stage_dir):
            order.append("syncfs-fd")
            return real_open_syncfs(stage_dir)

        def tracked_open(path, mode="r", *a, **k):
            if "w" in mode and ".keelstate-partial-" in str(path):
                order.append("write")
            return real_open(path, mode, *a, **k)

        with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), mock.patch.object(p, "_syncfs_supported_fs", return_value=True), \
                mock.patch.object(p, "_open_syncfs_fd", side_effect=open_syncfs), \
                mock.patch("builtins.open", side_effect=tracked_open):
            self.store.restore("latest", to_dir=str(self.root / "out"))
        self.assertEqual(order[0], "syncfs-fd")
        self.assertIn("write", order)

    def test_verify_only_never_syncs(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        with mock.patch.object(p, "_syncfs_fd", side_effect=AssertionError("verify-only synced")):
            self.assertTrue(self.store.restore("latest", verify_only=True)["verified"])

    def test_syncfs_only_on_known_local_filesystems(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        for i, (fstype, expect_syncfs) in enumerate(
            (("ext4", True), ("btrfs", True), ("xfs", False), ("overlay", False), ("nfs4", False), (None, False))
        ):
            calls = []
            real = p._syncfs_fd
            parallel = []
            real_finish = p._RestoreSyncer.finish

            def counting(fd):
                calls.append(fd)
                return real(fd)

            def finish(syncer):
                parallel.append(True)
                return real_finish(syncer)

            dest = self.root / f"fs-{i}"
            with mock.patch.object(p, "_syncfs_reports_errors", return_value=True), \
                    mock.patch.object(p, "_mount_fs_type", return_value=fstype), \
                    mock.patch.object(p, "_syncfs_fd", side_effect=counting), \
                    mock.patch.object(p, "_source_is_fuse", return_value=False), \
                    mock.patch.object(p._RestoreSyncer, "finish", finish):
                self.store.restore("latest", to_dir=str(dest))
            self.assertEqual(bool(calls), expect_syncfs, fstype)
            # Unsupported filesystems keep the previous parallel per-file synchronizer.
            self.assertEqual(bool(parallel), not expect_syncfs, fstype)
            self.assert_same_tree(dest)
        self.assertFalse(self.leftovers())

    def test_parallel_init_failure_cleans_staging(self):
        self.small_files()
        self.store.snapshot(str(self.src))
        with mock.patch.object(p._ChunkReader, "enable_parallel", side_effect=MemoryError("boom")):
            with self.assertRaises(MemoryError):
                self.store.restore("latest", to_dir=str(self.root / "out"))
        self.assertFalse(self.leftovers())

    @unittest.skipUnless(sys.platform.startswith("linux") and os.path.isdir("/proc/self/fdinfo"), "Linux fdinfo required")
    def test_mount_detection_uses_descriptor_mount_id(self):
        stage = str(self.src)
        real_open = open

        def detect(mountinfo=None, fdinfo=None):
            def fake(path, *a, **k):
                name = str(path)
                if name == "/proc/self/mountinfo" and mountinfo is not None:
                    return io.BytesIO(mountinfo)
                if name.startswith("/proc/self/fdinfo/") and fdinfo is not None:
                    return io.BytesIO(fdinfo)
                return real_open(path, *a, **k)
            with mock.patch("builtins.open", side_effect=fake):
                return p._mount_fs_type(stage)

        # The hidden longer mount is ext4; the descriptor actually belongs to NFS (id 42).
        enc = os.fsencode(os.path.realpath(stage))
        table = (b"30 1 8:1 / " + enc + b" rw - ext4 /dev/sda1 rw\n"
                 b"42 1 0:5 / / rw shared:2 - nfs4 server:/export rw\n")
        self.assertEqual(detect(table, b"pos:\t0\nmnt_id:\t42\n"), "nfs4")
        self.assertEqual(detect(table, b"mnt_id:\t30\n"), "ext4")
        self.assertIsNone(detect(table, b"pos:\t0\n"))
        self.assertIsNone(detect(table, b"mnt_id:\t99\n"))
        self.assertIsNone(detect(table + table, b"mnt_id:\t42\n"))
        self.assertIsInstance(p._mount_fs_type(stage), str)
        self.assertIsNone(p._mount_fs_type(os.path.join(stage, "missing")))

    def test_kernel_gate_requires_linux_5_17(self):
        cases = {"5.7.19": False, "5.8.0": False, "5.16.20": False, "5.17.0": True, "6.12.115+": True, "4.19.0-1": False}
        for release, expected in cases.items():
            uname = os.uname_result(("Linux", "h", release, "v", "x86_64"))
            with mock.patch.object(p.os, "uname", return_value=uname), \
                    mock.patch.object(p.sys, "platform", "linux"):
                self.assertEqual(p._syncfs_reports_errors(), expected, release)

    def test_pipelined_decode_matches_serial_and_spans_windows(self):
        self.multi_window_files()
        self.store.snapshot(str(self.src))
        readers = []
        original = p._ChunkReader._stage_next

        def spy(reader):
            original(reader)
            readers.append(reader.staged is not None)

        with mock.patch.object(p._ChunkReader, "_stage_next", spy), \
                mock.patch.object(p, "_available_cpus", return_value=4):
            self.store.restore("latest", to_dir=str(self.root / "parallel"))
            self.assertTrue(self.store.restore("latest", verify_only=True)["verified"])
        self.assertIn(True, readers, "decode windows were not pipelined")
        self.assert_same_tree(self.root / "parallel")
        with mock.patch.object(p._ChunkReader, "enable_parallel", lambda self, m, c: None):
            self.store.restore("latest", to_dir=str(self.root / "serial"))
        self.assert_same_tree(self.root / "serial")
        self.no_workers()

    def test_pipelined_decode_reports_corruption_in_later_window(self):
        self.multi_window_files()
        result = self.store.snapshot(str(self.src))
        m = self.store.fetch_manifest(result["uberblock"])
        chunks = [c for fe in m["files"] for c in fe["chunks"]]
        self.assertGreater(len(chunks), 130)
        chunk = chunks[100]
        key = m["referenced_packs"][chunk[1]]
        data = bytearray(self.mock.objects[key]["data"])
        data[chunk[2] + p.CHUNK_HDR_SIZE + p.NONCE_SIZE] ^= 1
        self.mock.objects[key]["data"] = bytes(data)
        for action in (
            lambda: self.store.restore("latest", to_dir=str(self.root / "bad")),
            lambda: self.store.restore("latest", verify_only=True),
        ):
            with self.assertRaises(p.VerificationError):
                action()
        self.assertFalse((self.root / "bad").exists())
        self.assertFalse(self.leftovers())
        self.no_workers()


if __name__ == "__main__":
    unittest.main()
