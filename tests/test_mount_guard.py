#!/usr/bin/env python3
"""Regression tests for mount-leak checks in the presence of parallel tests."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mount_guard


def entry(number, path, source="tmpfs", fstype="tmpfs", options="rw"):
    encode = lambda s: str(s).replace(" ", chr(92) + "040")
    return f"{number} 1 0:{number} / {encode(path)} rw - {fstype} {encode(source)} {options}\n"


class MountGuardTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="mount-guard-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / "test"
        self.other = Path(self.tmp.name) / "other"
        self.root.mkdir()
        self.other.mkdir()
        self.table = entry(1, "/")
        original = Path.read_text

        def read_text(path, *args, **kwargs):
            if str(path) == "/proc/self/mountinfo":
                return self.table
            return original(path, *args, **kwargs)

        patcher = mock.patch.object(Path, "read_text", read_text)
        patcher.start()
        self.addCleanup(patcher.stop)

    def guard(self):
        g = mount_guard.MountGuard(self.root)
        self.addCleanup(g.close)
        return g

    def launch(self, *args):
        mount_guard._audit("subprocess.Popen", (args[0], list(args), None, None))

    def test_unrelated_parallel_mounts_are_ignored(self):
        self.table += entry(2, self.other / "existing")
        g = self.guard()
        self.table = entry(1, "/") + entry(3, self.other / "new")
        # A sibling whose name starts with the test directory is not inside it.
        self.table += entry(4, str(self.root) + "-sibling")
        g.assert_unchanged(self)

    def test_mount_inside_test_directory_is_detected(self):
        for suffix in ("mnt", "mount with spaces"):
            with self.subTest(suffix=suffix):
                g = self.guard()
                self.table += entry(5, self.root / suffix)
                with self.assertRaises(AssertionError):
                    g.assert_unchanged(self)
                self.table = entry(1, "/")

    def test_mount_served_by_test_socket_outside_directory_is_detected(self):
        g = self.guard()
        self.table += entry(6, self.other, "unix:" + str(self.root / "9p.sock"), "fuse.zerofs")
        with self.assertRaises(AssertionError):
            g.assert_unchanged(self)

    def test_overlay_using_test_directory_is_detected(self):
        g = self.guard()
        self.table += entry(7, self.other, "overlay", "overlay", f"rw,lowerdir={self.root}/lower")
        with self.assertRaises(AssertionError):
            g.assert_unchanged(self)

    def test_mount_command_outside_test_directory_is_detected(self):
        g = self.guard()
        self.launch("zerofs", "mount", "unix:/unrelated/socket", str(self.other), "--access", "owner")
        self.table += entry(8, self.other, "unix:/unrelated/socket", "fuse.zerofs")
        with self.assertRaises(AssertionError):
            g.assert_unchanged(self)

    def test_removing_an_existing_test_mount_is_detected(self):
        self.table += entry(9, self.root / "mnt")
        g = self.guard()
        self.table = entry(1, "/")
        with self.assertRaises(AssertionError):
            g.assert_unchanged(self)

    def test_unmount_command_for_external_mount_is_detected(self):
        self.table += entry(10, self.other)
        g = self.guard()
        self.launch("fusermount3", "-u", str(self.other))
        self.table = entry(1, "/")
        with self.assertRaises(AssertionError):
            g.assert_unchanged(self)

    def test_actual_subprocess_audit_event_is_recorded(self):
        g = self.guard()
        with self.assertRaises(FileNotFoundError):
            subprocess.run([str(self.other / "fusermount3"), "-u", str(self.other)], check=False)
        self.assertIn(str(self.other), g.paths)
        g.assert_unchanged(self)


if __name__ == "__main__":
    unittest.main(verbosity=2)
