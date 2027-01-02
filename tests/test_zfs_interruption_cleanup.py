#!/usr/bin/env python3
"""Interrupted restore and transfer cleanup; in-memory ZFS and local helper processes only."""
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import zfs_gate_hermetic  # noqa: F401
from test_zfs_repl_data_audit import Base
from backends import BackendIOError, BackendOpError
from backends import zfs_repl
from backends.zfs import ZfsCmdResult


class RestoreInterruptionTests(Base):
    def prepare(self):
        self.p = self.pitr()
        self.s = self.p.snapshot()
        self.original = self.src.datasets[self.ds]["guid"]
        self.assertEqual(self.src.datasets[self.ds]["mounted"], "yes")
        self.original_run = self.src.run
        self.action = None
        self.src.run = self.wrapped

    def wrapped(self, cmd, **kw):
        argv = list(cmd)
        if is_rename(argv) and argv[-1] in self.src.datasets and not (
                self.action is not None and getattr(self, "in_action", False)):
            # Real OpenZFS never overwrites an existing dataset when renaming.
            if kw.get("check", True):
                raise BackendOpError("dataset already exists")
            return ZfsCmdResult(1, "", "dataset already exists")
        if self.action is not None:
            result = self.action(argv)
            if isinstance(result, ZfsCmdResult):
                return result
        if argv == ["zfs", "get", "-Hp", "-o", "value", "origin", self.ds]:
            d = self.src.datasets.get(self.ds)
            if d is None:
                return ZfsCmdResult(1, "", "dataset does not exist")
            return ZfsCmdResult(0, d.get("_origin_snap", "-") + "\n", "")
        return self.original_run(cmd, **kw)

    def assert_original(self):
        self.assertEqual(self.src.datasets[self.ds]["guid"], self.original)
        self.assertEqual(self.src.datasets[self.ds]["mounted"], "yes")
        self.assertFalse([d for d in self.src.datasets if d.startswith(self.ds + "-prerestore-")])

    def test_failed_initial_rename_remounts_original(self):
        self.prepare()
        fired = []
        def action(a):
            if a[:3] == ["zfs", "rename", self.ds] and not fired:
                fired.append(1)
                raise BackendOpError("rename failed")
        self.action = action
        with self.assertRaisesRegex(BackendOpError, "rename failed"):
            self.p.restore(self.s["short_name"], promote=True)
        self.assert_original()

    def test_timeout_after_unmount_remounts_original(self):
        self.prepare()
        def action(a):
            if a == ["zfs", "unmount", self.ds]:
                self.action = None
                self.original_run(a)
                raise BackendIOError("unmount timed out")
        self.action = action
        with self.assertRaisesRegex(BackendIOError, "unmount timed out"):
            self.p.restore(self.s["short_name"], promote=True)
        self.assert_original()

    def test_timeout_after_initial_rename_restores_original(self):
        self.prepare()
        def action(a):
            if a[:3] == ["zfs", "rename", self.ds]:
                self.action = None
                self.original_run(a)
                raise BackendIOError("rename timed out")
        self.action = action
        with self.assertRaisesRegex(BackendIOError, "rename timed out"):
            self.p.restore(self.s["short_name"], promote=True)
        self.assert_original()

    def test_timeout_after_replacement_clone_removes_only_that_clone(self):
        self.prepare()
        def action(a):
            if a[:2] == ["zfs", "clone"] and a[-1] == self.ds:
                self.action = None
                self.original_run(a)
                raise BackendIOError("clone timed out")
        self.action = action
        with self.assertRaisesRegex(BackendIOError, "clone timed out"):
            self.p.restore(self.s["short_name"], promote=True)
        self.assert_original()

    def test_unverified_replacement_is_not_destroyed(self):
        for mode in ("foreign", "unreadable"):
            with self.subTest(mode=mode):
                if mode == "unreadable":
                    self.tearDown()
                    self.doCleanups()
                    self.setUp()
                self.prepare()
                state = {}
                def action(a):
                    if a[:2] == ["zfs", "clone"] and a[-1] == self.ds:
                        self.original_run(a)
                        if mode == "foreign":
                            self.src.datasets[self.ds]["_origin_snap"] = "ks_a/other@snapshot"
                        state["guid"] = self.src.datasets[self.ds]["guid"]
                        state["old"] = a[-2].split("@")[0]
                        raise BackendIOError("clone timed out")
                    if mode == "unreadable" and state and a == [
                            "zfs", "get", "-Hp", "-o", "value", "origin", self.ds]:
                        return ZfsCmdResult(1, "", "permission denied")
                self.action = action
                with self.assertRaises(BackendIOError):
                    self.p.restore(self.s["short_name"], promote=True)
                self.assertEqual(self.src.datasets[self.ds]["guid"], state["guid"])
                self.assertEqual(self.src.datasets[state["old"]]["guid"], self.original)

    def test_immediate_retry_after_failed_restore_uses_unique_snapshot(self):
        self.prepare()
        from backends import zfs
        fired = []

        def action(a):
            if a[:2] == ["zfs", "snapshot"] and a[-1] in self.src.snapshots:
                return ZfsCmdResult(1, "", "dataset already exists")
            if a[:2] == ["zfs", "clone"] and a[-1] == self.ds and not fired:
                fired.append(True)
                raise BackendOpError("clone failed")

        self.action = action
        now = zfs._now_utc()
        with mock.patch.object(zfs, "_now_utc", return_value=now):
            with self.assertRaisesRegex(BackendOpError, "clone failed"):
                self.p.restore(self.s["short_name"], promote=True)
            result = self.p.restore(self.s["short_name"], promote=True)
        self.assertTrue(result["verified"])
        pre = [n for n in self.src.snapshots if "@ks-pre-restore-" in n]
        self.assertEqual(len(pre), 2, pre)

    def test_keyboard_interrupt_rolls_back_replacement(self):
        self.prepare()
        def action(a):
            if a == ["zfs", "mount", self.ds]:
                self.action = None
                raise KeyboardInterrupt()
        self.action = action
        with self.assertRaises(KeyboardInterrupt):
            self.p.restore(self.s["short_name"], promote=True)
        self.assert_original()


def is_rename(argv):
    return argv[:2] == ["zfs", "rename"]


class PipelineInterruptionTests(unittest.TestCase):
    def setUp(self):
        self.procs = []
        self.real_popen = subprocess.Popen
        self.addCleanup(self.cleanup)

    def cleanup(self):
        for p in self.procs:
            if p.poll() is None:
                p.kill()
            p.wait()
            for stream in (p.stdin, p.stdout, p.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass

    def sender(self):
        return [sys.executable, "-c", "import time; time.sleep(30)"]

    def record(self, argv, **kw):
        p = self.real_popen(argv, **kw)
        self.procs.append(p)
        return p

    def test_receiver_start_failure_stops_sender(self):
        def spawn(argv, **kw):
            if self.procs:
                raise FileNotFoundError("receiver missing")
            return self.record(argv, **kw)
        with mock.patch.object(zfs_repl.subprocess, "Popen", side_effect=spawn):
            with self.assertRaisesRegex(FileNotFoundError, "receiver missing"):
                zfs_repl._default_pipe_send_recv(self.sender(), ["receiver"])
        self.assertIsNotNone(self.procs[0].poll())
        self.assertTrue(self.procs[0].stdout.closed)
        self.assertTrue(self.procs[0].stderr.closed)

    def test_drain_thread_start_failure_stops_both_processes(self):
        with mock.patch.object(zfs_repl.subprocess, "Popen", side_effect=self.record):
            with mock.patch.object(zfs_repl.threading.Thread, "start", side_effect=RuntimeError("no thread")):
                with self.assertRaisesRegex(RuntimeError, "no thread"):
                    zfs_repl._default_pipe_send_recv(self.sender(), self.sender())
        self.assertEqual(len(self.procs), 2)
        for p in self.procs:
            self.assertIsNotNone(p.poll())

    def test_interrupt_during_throttling_stops_sender(self):
        sender = [sys.executable, "-c",
                  "import os,time; os.write(1,b'x'*65536); time.sleep(30)"]
        receiver = [sys.executable, "-c", "import sys; sys.stdin.buffer.read()"]
        real_sleep = zfs_repl.time.sleep
        interrupted = []
        def interrupt_once(seconds):
            if not interrupted:
                interrupted.append(True)
                raise KeyboardInterrupt()
            real_sleep(seconds)
        with mock.patch.object(zfs_repl.subprocess, "Popen", side_effect=self.record):
            with mock.patch.object(zfs_repl.time, "sleep", side_effect=interrupt_once):
                with self.assertRaises(KeyboardInterrupt):
                    zfs_repl._default_pipe_send_recv(sender, receiver, max_bytes=65536, bandwidth_mbps=0.001)
        for p in self.procs:
            self.assertIsNotNone(p.poll())

    def test_successful_pipeline(self):
        sender = [sys.executable, "-c", "import os; os.write(1,b'abc')"]
        receiver = [sys.executable, "-c", "import sys; sys.exit(0 if sys.stdin.buffer.read()==b'abc' else 1)"]
        count, _ = zfs_repl._default_pipe_send_recv(sender, receiver)
        self.assertEqual(count, 3)

    def test_ssh_close_removes_control_directory_on_timeout(self):
        for error in (subprocess.TimeoutExpired(["ssh"], 5), FileNotFoundError("ssh")):
            with self.subTest(error=type(error).__name__):
                runner = zfs_repl.SshZfsRunner("example-host")
                directory = Path(runner._own_ctrl_dir)
                self.addCleanup(lambda d=directory: d.rmdir() if d.exists() else None)
                with mock.patch.object(zfs_repl.subprocess, "run", side_effect=error):
                    with self.assertRaises(type(error)):
                        runner.close()
                self.assertFalse(directory.exists())
                self.assertIsNone(runner._own_ctrl_dir)


if __name__ == "__main__":
    unittest.main()
