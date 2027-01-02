#!/usr/bin/env python3
"""Regression tests for test-harness removal of restricted directories."""
import contextlib
import io
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "experiments"))
import _proc


class HarnessCleanupTests(unittest.TestCase):
    def setUp(self):
        if os.geteuid() == 0:
            self.skipTest("root can remove directories regardless of permission bits")
        self.tmp = tempfile.TemporaryDirectory(prefix="harness-cleanup-")
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.root = base / "test"
        self.root.mkdir()
        self.outside = base / "outside"
        self.outside.mkdir()
        self.external = self.outside / "file"
        self.external.write_text("keep")
        self.external.chmod(0o400)
        self.outside.chmod(0o500)
        self.addCleanup(self.restore)

    def restore(self):
        if self.outside.exists():
            self.outside.chmod(0o700)
        if self.root.is_symlink():
            self.root.unlink()
        elif self.root.exists():
            _proc._remove_dir(str(self.root))

    def mode(self, path):
        return stat.S_IMODE(os.lstat(path).st_mode)

    def assert_external_unchanged(self):
        self.assertEqual(self.external.read_text(), "keep")
        self.assertEqual(self.mode(self.external), 0o400)
        self.assertEqual(self.mode(self.outside), 0o500)

    def test_nested_restricted_directories_are_removed_without_following_links(self):
        parent = self.root / "parent"
        work = parent / "work"
        nested = work / "nested"
        nested.mkdir(parents=True)
        (nested / "data").write_text("data")
        os.link(self.external, nested / "hardlink")
        (nested / "outside-dir").symlink_to(self.outside, target_is_directory=True)
        (work / "outside-file").symlink_to(self.external)
        (work / "broken").symlink_to(self.outside / "missing")
        nested.chmod(0o000)
        work.chmod(0o555)
        parent.chmod(0o500)
        self.root.chmod(0o000)

        before = set(os.listdir("/proc/self/fd"))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            _proc._remove_dir(str(self.root))
        self.assertFalse(os.path.lexists(self.root), err.getvalue())
        self.assertEqual(err.getvalue(), "")
        self.assertEqual(set(os.listdir("/proc/self/fd")), before)
        self.assert_external_unchanged()

    def test_root_symlink_does_not_remove_or_chmod_target(self):
        self.root.rmdir()
        self.root.symlink_to(self.outside, target_is_directory=True)
        with contextlib.redirect_stderr(io.StringIO()):
            _proc._remove_dir(str(self.root))
        self.assertTrue(self.root.is_symlink())
        self.assert_external_unchanged()

    def test_remaining_mount_prevents_removal_and_permission_changes(self):
        work = self.root / "work"
        work.mkdir()
        work.chmod(0o500)
        with mock.patch.object(_proc, "mounts", return_value=[{"mnt": str(work)}]):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                _proc._remove_dir(str(self.root))
            remaining = self.mode(work) if work.exists() else None
        work.chmod(0o700)
        self.assertEqual(remaining, 0o500)
        self.assertIn("mount still present", err.getvalue())

    def test_hidden_mount_is_detected_by_mount_identity(self):
        work = self.root / "work"
        mounted = work / "mounted"
        mounted.mkdir(parents=True)
        mounted.chmod(0o500)
        work.chmod(0o000)
        self.root.chmod(0o000)
        original = _proc._mount_id
        mounted_identity = None

        # Simulate a bind mount hidden by an inaccessible parent directory.
        def identify(fd):
            nonlocal mounted_identity
            location = os.readlink(f"/proc/self/fd/{fd}")
            if location == str(mounted):
                mounted_identity = True
                return original(fd) + 1000000
            return original(fd)

        with mock.patch.object(_proc, "mounts", return_value=[]), mock.patch.object(_proc, "_mount_id", side_effect=identify), mock.patch.object(_proc, "_orig_rmtree") as remove:
            with contextlib.redirect_stderr(io.StringIO()) as err:
                _proc._remove_dir(str(self.root))
        self.assertIsNotNone(mounted_identity)
        remove.assert_not_called()
        root_mode = self.mode(self.root)
        self.root.chmod(0o700)
        work_mode = self.mode(work)
        work.chmod(0o700)
        self.assertEqual(root_mode, 0o000)
        self.assertEqual(work_mode, 0o000)
        self.assertEqual(self.mode(mounted), 0o500)
        self.assertTrue(mounted.is_dir())
        self.assertIn("mount still present", err.getvalue())

    def test_mount_under_symlinked_parent_is_preserved(self):
        alias = Path(self.tmp.name) / "alias"
        alias.symlink_to(Path(self.tmp.name), target_is_directory=True)
        work = self.root / "work"
        work.mkdir()
        work.chmod(0o500)
        with mock.patch.object(_proc, "mounts", return_value=[{"mnt": os.path.realpath(work)}]):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                _proc._remove_dir(str(alias / "test"))
        self.assertEqual(self.mode(work), 0o500)
        self.assertIn("mount still present", err.getvalue())

    def test_persistent_removal_failure_is_reported(self):
        with mock.patch.object(_proc, "_orig_rmtree", side_effect=PermissionError("denied")):
            with contextlib.redirect_stderr(io.StringIO()) as err:
                _proc._remove_dir(str(self.root))
        self.assertTrue(self.root.is_dir())
        self.assertIn("could not remove", err.getvalue())


if __name__ == "__main__":
    unittest.main()
