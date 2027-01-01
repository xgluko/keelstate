#!/usr/bin/env python3
"""Offline promote ordering, optional dependencies and lifecycle waits."""
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
loader = SourceFileLoader("grailctl", str(ROOT / "bin/grailctl"))
ctl = module_from_spec(spec_from_loader(loader.name, loader))
loader.exec_module(ctl)
ws = ctl.lib


class PromoteTests(unittest.TestCase):
    def test_returning_host_uses_fresh_owner_not_local_verifier(self):
        salt, digest = ws.make_password_verifier("ds", "correct-password")
        local = dict(pw_salt=salt, pw_verifier=digest)
        store = mock.Mock()
        for password, remote, result in [
            ("correct-password", local, True),
            ("wrong-password", local, False),
            ("correct-password", dict(local, pw_verifier="legacy"), False),
            ("correct-password", dict(local, pw_verifier="é"), False),
            ("correct-password", dict(local, pw_salt="different"), False),
            ("correct-password", None, None),
        ]:
            with self.subTest(remote=remote, password=password):
                store.get_owner.return_value = remote, "etag"
                self.assertEqual(ctl._read_promote_owner(store, "ds", password, local), (remote, result))

    def test_derive_overlaps_get(self):
        started, fetched = threading.Event(), threading.Event()
        expected = ws._VERIFIER_PREFIX + "b" * 64

        def derive(*args):
            started.set()
            self.assertTrue(fetched.wait(2))
            return "a" * 32, expected

        def get_owner(dataset):
            self.assertTrue(started.wait(2))
            fetched.set()
            return dict(pw_salt="a" * 32, pw_verifier=expected), "etag"

        store = mock.Mock(get_owner=get_owner)
        with mock.patch.object(ws, "make_password_verifier", derive):
            self.assertTrue(ctl._read_promote_owner(store, "ds", "password", {"pw_salt": "a" * 32})[1])

    def test_changed_salt_restarts_before_stale_worker_joins(self):
        old, new = "a" * 32, "b" * 32
        expected = ws._VERIFIER_PREFIX + "c" * 64
        owner = dict(pw_salt=new, pw_verifier=expected)
        store = mock.Mock()
        store.get_owner.return_value = owner, "etag"
        restarted, finished = threading.Event(), threading.Event()

        def derive(dataset, password, salt):
            if salt == old:
                if restarted.wait(2):
                    finished.set()
                return old, "discarded"
            self.assertEqual(salt, new)
            restarted.set()
            return new, expected

        with mock.patch.object(ws, "make_password_verifier", derive):
            result = ctl._read_promote_owner(store, "ds", "password", {"pw_salt": old})
        self.assertEqual(result, (owner, True))
        self.assertTrue(finished.is_set())

    def test_worker_failure_cannot_authorize(self):
        owner = dict(pw_salt="a" * 32, pw_verifier=ws._VERIFIER_PREFIX + "b" * 64)
        self.store.get_owner.return_value = owner, "etag"
        with mock.patch.object(ws, "make_password_verifier", side_effect=RuntimeError("failed")):
            self.assertEqual(ctl._read_promote_owner(self.store, "ds", "password", owner), (owner, None))

    def test_lifecycle_parser_matches_full_parser(self):
        full = ctl.build_parser()
        for cmd, options in (("promote", ["--expect-epoch", "2", "--reuse-if-owner"]),
                             ("status", []), ("flush", ["--pitr-force"]), ("unmount", ["--epoch", "4"])):
            argv = [cmd, "--dataset", "ds", "--json", *options]
            self.assertEqual(ctl.build_parser(cmd).parse_args(argv), full.parse_args(argv))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = dict(registry_dir=tmp.name, runtime_dir=tmp.name, host_id="a",
                        password="wrong-password", guard_mode="rootless", zerofs_bin=sys.executable,
                        s3_url="s3://test", sync_profile="default")
        self.args = ctl.build_parser().parse_args(["promote", "--dataset", "ds"])
        self.store = mock.Mock()
        self.store.promote_epoch.return_value = (dict(epoch=2, generation=1), "etag")
        for patch in [mock.patch.object(ctl, "_make_epoch_store", return_value=self.store),
                      mock.patch.object(ctl, "_check_admission_and_budget"),
                      mock.patch.object(ctl.shutil, "which", return_value="fusermount3"),
                      mock.patch.object(os.path, "exists", side_effect=lambda p, exists=os.path.exists:
                                        p == "/dev/fuse" or exists(p)),
                      mock.patch.object(ctl, "_emit")]:
            patch.start()
            self.addCleanup(patch.stop)

    def test_rejected_ro_check_prevents_cas_and_mount(self):
        salt, digest = ws.make_password_verifier("ds", "correct-password")
        for record in [None, {"pw_salt": salt, "pw_verifier": "legacy"},
                       {"pw_salt": salt, "pw_verifier": digest}]:
            self.store.get_owner.return_value = record, None
            with mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=ws.InvalidPasswordError("bad")) as ro, \
                    mock.patch.object(ctl, "_mount_internal") as mount, \
                    mock.patch.object(ws, "terminate_pid") as stop:
                with self.assertRaises(ctl.GrailError) as err:
                    ctl.cmd_promote(self.args, self.cfg, {})
                self.assertEqual(err.exception.reason, "invalid_password")
                ro.assert_called_once()
                self.store.promote_epoch.assert_not_called()
                self.store.update_password_verifier.assert_not_called()
                mount.assert_not_called()
                stop.assert_not_called()

    def test_legacy_replacement_published_only_after_open(self):
        self.store.get_owner.return_value = (dict(pw_salt="salt", pw_verifier="legacy"), None)
        started, opened = threading.Event(), threading.Event()

        def derive(*args):
            started.set()
            self.assertTrue(opened.wait(2))
            return "new-salt", "new-verifier"

        def mount(*args, **kwargs):
            self.assertTrue(started.wait(2))
            self.store.update_password_verifier.assert_not_called()
            opened.set()
            return {}

        with mock.patch.object(ws, "verify_zerofs_password_ro") as ro, \
                mock.patch.object(ws, "make_password_verifier", derive), \
                mock.patch.object(ctl, "_mount_internal", mount):
            self.store.promote_epoch.side_effect = lambda *a, **kw: (
                ro.assert_called_once() or self.store.promote_epoch.return_value)
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)
            self.store.update_password_verifier.assert_called_once_with("ds", "a", 2, "new-salt", "new-verifier")

    def test_failed_open_does_not_publish_replacement(self):
        self.store.get_owner.return_value = (None, None)
        self.store.last_replaced_rec = None
        with mock.patch.object(ws, "verify_zerofs_password_ro", return_value="empty"), \
                mock.patch.object(ctl, "_mount_internal", side_effect=RuntimeError("open failed")):
            with self.assertRaisesRegex(RuntimeError, "open failed"):
                ctl.cmd_promote(self.args, self.cfg, {})
            self.store.update_password_verifier.assert_not_called()

    def test_missing_pitr_dependency(self):
        with mock.patch.dict(sys.modules, {"pitr_lib": None}), \
                mock.patch.object(ctl, "pitr_lib", None), mock.patch.object(ctl, "_PITR_IMPORT_ERR", None):
            with self.assertRaises(ctl.GrailError) as err:
                ctl._make_pitr_store({}, "ds")
            self.assertEqual(err.exception.reason, "pitr_unavailable")


class WaitTests(unittest.TestCase):
    def test_exit_even_with_stale_path(self):
        proc = mock.Mock()
        proc.poll.return_value = 1
        with mock.patch.object(ws.time, "sleep") as sleep:
            self.assertFalse(ws.wait_for_file(__file__, proc=proc))
            self.assertFalse(ws.wait_for_mount("/mnt", proc=proc))
            sleep.assert_not_called()

    def test_timeout_and_final_probe(self):
        for ready in (False, True):
            with mock.patch.object(ws.time, "monotonic", side_effect=[0, 0, .001]), \
                    mock.patch.object(ws.time, "sleep") as sleep, \
                    mock.patch.object(ws, "is_fuse_mounted", side_effect=[False, ready]):
                self.assertEqual(ws.wait_for_mount("/mnt", timeout=.001), ready)
                sleep.assert_called_once_with(.001)

    def test_detached_or_replaced_mount_needs_no_sleep_or_lazy_fallback(self):
        for unmount in (ws.try_clean_unmount_fuse, ws.unmount_fuse):
            with mock.patch.object(ws, "is_fuse_mounted", side_effect=[True, False]) as mounted, \
                    mock.patch.object(ws.subprocess, "run", return_value=mock.Mock(returncode=0)) as run, \
                    mock.patch.object(ws.time, "sleep") as sleep:
                self.assertTrue(unmount("/mnt", expected_mount_id=12))
                mounted.assert_called_with("/mnt", expected_mount_id=12)
                run.assert_called_once()
                sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
