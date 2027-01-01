#!/usr/bin/env python3
"""Offline promote ordering, optional dependencies and lifecycle waits."""
from contextlib import nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import json
import os
from pathlib import Path
import subprocess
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
    def cold_session(self):
        tmp = tempfile.TemporaryDirectory(dir="/dev/shm")
        self.addCleanup(tmp.cleanup)
        self.cfg.update(runtime_dir=tmp.name, password="correct-password")
        salt, verifier = ws.derive_pbkdf2_verifier("ds", self.cfg["password"])
        owner = dict(epoch=1, pitr_ring=False, pw_salt=salt, pw_verifier=verifier)
        self.store.get_owner.return_value = owner, "initial"
        return owner, Path(tmp.name) / ".pw_session_key", Path(tmp.name) / "workspaces/ds/pw_session.json"

    def session(self):
        owner, key, proof = self.cold_session()
        with mock.patch.object(ctl, "_mount_internal", return_value={}):
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)
        self.store.promote_epoch.assert_called_once_with(
            "ds", "a", expect_epoch=None, initial_owner=(owner, "initial"), extra_fields={"pitr_ring": False})
        self.store.reset_mock()
        return owner, key, proof

    def preflight_session(self):
        _, _, proof = self.cold_session()
        self.cfg.update(access_key="ak", secret_key="sk", s3_endpoint="https://example.test",
                        bucket="test", prefix="", budget=dict(class_a_warn=10, class_a_hard_limit=20))
        self.store.client.check_bucket_access.return_value = True
        sudo = mock.patch.object(ctl, "_sudo_nopass_available", return_value=False)
        sudo.start()
        self.addCleanup(sudo.stop)
        return proof

    def test_private_session_under_group_writable_umask(self):
        self.preflight_session()
        base = Path(self.cfg["runtime_dir"])
        old_umask = os.umask(0o002)
        try:
            for command in (ctl.cmd_preflight, ctl.cmd_promote):
                runtime = base / command.__name__
                self.cfg["runtime_dir"] = str(runtime)
                workspace = runtime / "workspaces" / "ds"
                with self.subTest(command=command.__name__), mock.patch.object(ctl, "_mount_internal", return_value={}):
                    self.assertEqual(command(self.args, self.cfg, {}), 0)
                    for directory in (runtime, workspace.parent, workspace):
                        self.assertEqual(directory.stat().st_mode & 0o7777, 0o700)
                    self.assertTrue((workspace / "pw_session.json").is_file())
                    with mock.patch.object(ws, "verify_password_verifier", side_effect=AssertionError), \
                            mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=AssertionError):
                        self.assertEqual(command(self.args, self.cfg, {}), 0)
        finally:
            os.umask(old_umask)

    def test_save_repairs_owned_directories_and_rejects_symlinks(self):
        owner, key, proof = self.cold_session()
        args = (str(key.parent), "ds", self.cfg["password"], owner["pw_salt"], owner["pw_verifier"])
        proof.parent.mkdir(parents=True)
        for directory in (key.parent, proof.parent.parent, proof.parent):
            directory.chmod(0o775)
        ws.save_password_session(*args)
        self.assertTrue(ws.password_session_matches(*args))
        for directory in (key.parent, proof.parent.parent, proof.parent):
            self.assertEqual(directory.stat().st_mode & 0o7777, 0o700)

        target = key.parent / "target"
        target.mkdir()
        target.chmod(0o755)
        proof.parent.parent.rename(key.parent / "old")
        proof.parent.parent.symlink_to(target)
        ws.save_password_session(*args)
        self.assertEqual(target.stat().st_mode & 0o7777, 0o755)
        self.assertFalse(list(target.iterdir()))

    def test_runtime_rejects_foreign_owner_before_chmod(self):
        with tempfile.TemporaryDirectory() as runtime:
            os.chmod(runtime, 0o775)
            with mock.patch.object(os, "getuid", return_value=os.getuid() + 1):
                with self.assertRaises(PermissionError):
                    ws.ensure_runtime_dir(runtime, "ds")
            self.assertEqual(Path(runtime).stat().st_mode & 0o7777, 0o775)
            self.assertFalse(os.listdir(runtime))

    def test_preflight_warms_session_for_cold_promote(self):
        proof = self.preflight_session()
        self.assertEqual(ctl.cmd_preflight(self.args, self.cfg, {}), 0)
        self.assertTrue(proof.is_file())
        self.assertIs(ctl._emit.call_args.args[0]["secrets_ok"], True)
        self.args.expect_epoch = ctl._emit.call_args.args[0]["r2_epoch"]
        with mock.patch.object(ws.hashlib, "pbkdf2_hmac", side_effect=AssertionError), \
                mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=AssertionError), \
                mock.patch.object(ctl, "_mount_internal", return_value={}):
            self.assertEqual(ctl.cmd_preflight(self.args, self.cfg, {}), 0)
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)

    def test_preflight_wrong_password_does_not_write_proof(self):
        proof = self.preflight_session()
        self.cfg["password"] = "wrong-password"
        self.assertEqual(ctl.cmd_preflight(self.args, self.cfg, {}), 3)
        payload = ctl._emit.call_args.args[0]
        self.assertIs(payload["secrets_ok"], False)
        self.assertFalse(payload["ok"])
        self.assertTrue(payload["r2_ok"])
        self.assertFalse(proof.exists())

    def test_preflight_leaves_missing_and_legacy_verifiers_to_promote(self):
        proof = self.preflight_session()
        for owner in (dict(epoch=1), dict(epoch=1, pw_salt="salt", pw_verifier="legacy")):
            self.store.get_owner.return_value = owner, "initial"
            with self.subTest(owner=owner), mock.patch.object(ws, "verify_password_verifier", side_effect=AssertionError):
                self.assertEqual(ctl.cmd_preflight(self.args, self.cfg, {}), 0)
                self.assertFalse(proof.exists())

    def test_session_hit_uses_remote_and_skips_derivation(self):
        owner, key, proof = self.session()
        self.assertEqual(len(key.read_bytes()), 32)
        for f in (key, proof):
            self.assertEqual(f.stat().st_mode & 0o777, 0o600)
        self.assertEqual(set(json.loads(proof.read_text())), {"pw_salt", "pw_verifier", "mac"})
        with mock.patch.object(ws.hashlib, "pbkdf2_hmac", side_effect=AssertionError), \
                mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=AssertionError), \
                mock.patch.object(ctl, "_mount_internal", return_value={}):
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)
        self.store.get_owner.assert_called_once_with("ds")
        self.assertNotIn("mac", Path(ctl._state_path(self.cfg, "ds")).read_text())

    def test_wrong_password_and_remote_rotation_fail_before_cas(self):
        owner, _, _ = self.session()
        for password, remote in [
            ("wrong-password", owner),
            ("correct-password", dict(owner, pw_salt="changed")),
            ("correct-password", dict(owner, pw_verifier=ws._VERIFIER_PREFIX + "0" * 64)),
            ("correct-password", dict(owner, pw_verifier="legacy")),
            ("correct-password", None),
        ]:
            self.cfg["password"] = password
            self.store.get_owner.return_value = remote, "new"
            with self.subTest(remote=remote), \
                    mock.patch.object(ws.hashlib, "pbkdf2_hmac", wraps=ws.hashlib.pbkdf2_hmac) as derive, \
                    mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=ws.InvalidPasswordError("bad")), \
                    mock.patch.object(ws, "terminate_pid") as stop:
                with self.assertRaises(ctl.GrailError) as err:
                    ctl.cmd_promote(self.args, self.cfg, {})
                self.assertEqual(err.exception.reason, "invalid_password")
                if remote and ws.is_v2_password_verifier(remote["pw_verifier"]):
                    derive.assert_called_once()
                    self.assertEqual(derive.call_args.args[3], 600_000)
                self.store.promote_epoch.assert_not_called()
                stop.assert_not_called()

    def test_rotation_with_valid_new_salt_refreshes_session(self):
        owner, _, proof = self.session()
        salt, verifier = ws.derive_pbkdf2_verifier("ds", self.cfg["password"])
        self.store.get_owner.return_value = dict(owner, pw_salt=salt, pw_verifier=verifier), "rotated"
        with mock.patch.object(ws.hashlib, "pbkdf2_hmac", wraps=ws.hashlib.pbkdf2_hmac) as derive, \
                mock.patch.object(ws, "verify_zerofs_password_ro", side_effect=AssertionError), \
                mock.patch.object(ctl, "_mount_internal", return_value={}):
            for _ in range(2):
                self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)
            derive.assert_called_once()
        self.assertEqual(json.loads(proof.read_text())["pw_salt"], salt)

    def test_corrupt_session_or_missing_key_rederives(self):
        owner, key, proof = self.session()
        other = proof.parent.parent / "other"
        other.mkdir()
        (other / proof.name).write_bytes(proof.read_bytes())
        (other / proof.name).chmod(0o600)
        self.assertFalse(ws.password_session_matches(self.cfg["runtime_dir"], "other", self.cfg["password"],
                                                     owner["pw_salt"], owner["pw_verifier"]))
        for corrupt in (lambda: proof.write_text("{"), lambda: proof.write_text("[]"),
                        lambda: proof.write_text(json.dumps(dict(json.loads(proof.read_text()), mac="é"))),
                        lambda: proof.write_text(json.dumps(dict(json.loads(proof.read_text()), mac="0" * 64))),
                        lambda: proof.chmod(0o644), proof.unlink, key.unlink):
            corrupt()
            with mock.patch.object(ws.hashlib, "pbkdf2_hmac", wraps=ws.hashlib.pbkdf2_hmac) as derive, \
                    mock.patch.object(ctl, "_mount_internal", return_value={}):
                self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)
                derive.assert_called_once()

    def test_derive_overlaps_admission_and_finishes_before_cas(self):
        started, prepared, finished = threading.Event(), threading.Event(), threading.Event()
        owner = dict(pitr_ring=False, pw_salt="a" * 32, pw_verifier=ws._VERIFIER_PREFIX + "b" * 64)
        self.store.get_owner.return_value = owner, "etag"

        def verify(*args):
            self.store.get_owner.assert_called_once_with("ds")
            started.set()
            self.assertTrue(prepared.wait(2))
            finished.set()
            return True

        def admission(*args):
            self.assertTrue(started.wait(2))
            prepared.set()

        self.store.promote_epoch.side_effect = lambda *a, **kw: (
            self.assertTrue(finished.is_set()) or self.store.promote_epoch.return_value)
        with mock.patch.object(ws, "verify_password_verifier", verify), \
                mock.patch.object(ctl, "_check_admission_and_budget", admission), \
                mock.patch.object(ctl, "_mount_internal", return_value={}):
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {}), 0)

    def test_worker_failure_cannot_authorize(self):
        owner = dict(pitr_ring=False, pw_salt="a" * 32, pw_verifier=ws._VERIFIER_PREFIX + "b" * 64)
        self.store.get_owner.return_value = owner, "etag"
        with mock.patch.object(ws, "derive_pbkdf2_verifier", side_effect=RuntimeError("failed")):
            with self.assertRaisesRegex(RuntimeError, "failed"):
                ctl.cmd_promote(self.args, self.cfg, {})
        self.store.promote_epoch.assert_not_called()

    def test_pre_spawn_guard(self):
        with mock.patch.object(ctl.time, "monotonic", return_value=1.0):
            self.assertFalse(ctl._needs_spawn_check(0, False, .901))
            for args in [(1, False, .999), (0, True, .999), (0, False, .899), (0, False, None)]:
                self.assertTrue(ctl._needs_spawn_check(*args))

    def test_mount_checks_before_stalled_spawn_and_after_fresh_spawn(self):
        self.cfg.update(flush_secs=10, mem_gb=1, disk_gb=1)
        self.store.get_owner.return_value = (dict(owner="b", epoch=3), "later")
        for delay, predecessor, fresh in [(0, False, True), (.001, False, False), (0, True, False)]:
            self.store.reset_mock()
            with mock.patch.dict(os.environ, GRAIL_TEST_DELAY_BEFORE_SPAWN_SECS=str(delay)), \
                    mock.patch.object(ws, "write_zerofs_toml"), \
                    mock.patch.object(ws, "start_zerofs_pair", return_value=(None, None)) as start, \
                    mock.patch.object(ws, "get_mount_info", return_value=None):
                with self.assertRaises(ctl.GrailError) as caught:
                    ctl._mount_internal(self.cfg, "ds", "rootless", 2, 1, self.store,
                                        had_local_predecessor=predecessor, cas_started=ctl.time.monotonic())
                self.assertEqual(start.called, fresh)
                self.assertEqual(caught.exception.reason, "fenced_during_promote" if fresh else "fenced_before_spawn")
                self.store.get_owner.assert_called_once_with("ds")

    def test_watchdog_update_syncs_file_only(self):
        path = os.path.join(self.cfg["registry_dir"], "state.json")
        with mock.patch.object(os, "fdatasync") as data_sync, mock.patch.object(os, "fsync") as sync:
            ws.write_json_atomic(path, {"status": "mounted"})
            ws.write_json_atomic(path, {"status": "mounted", "watchdog_pid": 42}, fsync_dir=False)
            self.assertEqual(data_sync.call_count, 2)
            sync.assert_called_once()
        self.assertEqual(ws.read_json_safe(path)["watchdog_pid"], 42)

    def test_initial_owner_create_and_idempotency(self):
        client = mock.Mock()
        client.request.return_value = (200, '"new"', b"")
        store = ctl.s3_epoch.EpochStore(client)
        rec, tag = store.promote_epoch("ds", "a", 0, "id", initial_owner=(None, None))
        self.assertEqual(client.request.call_args.kwargs["extra_headers"]["If-None-Match"], "*")
        self.assertEqual(store.promote_epoch("ds", "a", 0, "id", initial_owner=(rec, tag)), (rec, tag))
        with self.assertRaises(ctl.s3_epoch.EpochConflictError):
            store.promote_epoch("ds", "a", 0, initial_owner=(rec, tag))
        client.request.assert_called_once()

    def test_ambiguous_put_id_recovers_exact_predecessor(self):
        initial = dict(epoch=3, generation=4, owner="b")
        landed = dict(epoch=4, generation=5, owner="a", promote_id="operation")
        for response in [(412, None, b""), ctl.s3_epoch.S3RemoteTimeoutError("timeout")]:
            client = mock.Mock()
            client.request.side_effect = [response, (200, '"new"', json.dumps(landed).encode())]
            store = ctl.s3_epoch.EpochStore(client)
            result = store.promote_epoch("ds", "a", 3, "operation", initial_owner=(initial, "old"))
            self.assertEqual(result, (landed, "new"))
            self.assertEqual(store.last_replaced_rec, initial)
            self.assertEqual(client.request.call_count, 2)

    def test_initial_owner_retries_flush_but_rejects_new_winner_or_verifier(self):
        initial = dict(epoch=3, generation=4, owner="b", pw_verifier="old")
        for change in (dict(flushed_at="now", generation=5), dict(generation=3), dict(epoch=4), dict(pw_verifier="new")):
            fresh = dict(initial, **change)
            client = mock.Mock()
            client.request.side_effect = [(412, None, b""), (200, '"fresh"', json.dumps(fresh).encode()),
                                          (200, '"new"', b"")]
            store = ctl.s3_epoch.EpochStore(client)
            if "flushed_at" in change:
                rec, tag = store.promote_epoch("ds", "a", 3, initial_owner=(initial, "old"))
                self.assertEqual(rec["generation"], 6)
                self.assertEqual((rec["flushed_at"], tag, store.last_replaced_rec), ("now", "new", fresh))
                self.assertEqual(client.request.call_args.kwargs["extra_headers"]["If-Match"], '"fresh"')
            else:
                with self.assertRaises(ctl.s3_epoch.EpochConflictError):
                    store.promote_epoch("ds", "a", 3, initial_owner=(initial, "old"))
                self.assertEqual(client.request.call_count, 2)
            first, second = client.request.call_args_list[:2]
            self.assertEqual((first.args[0], second.args[0]), ("PUT", "GET"))
            self.assertEqual(first.kwargs["extra_headers"]["If-Match"], '"old"')

    def test_lifecycle_parser_matches_full_parser(self):
        full = ctl.build_parser()
        for cmd, options in (("promote", ["--expect-epoch", "2", "--reuse-if-owner"]),
                             ("preflight", []), ("status", []), ("flush", ["--pitr-force"]),
                             ("unmount", ["--epoch", "4"])):
            argv = [cmd, "--dataset", "ds", "--json", "--guard-mode", "rootless",
                    "--config", "cfg", "--r2-config", "none", *options]
            self.assertEqual(vars(ctl._fast_parse(argv)), vars(full.parse_args(argv)))
            self.assertEqual(ctl.build_parser(cmd).parse_args(argv), full.parse_args(argv))

    def test_cli_imports(self):
        argv = ["promote", "--guard-mode", "rootless", "--expect-epoch", "2", "--reuse-if-owner",
                "--json", "--config", "/missing/keelstate-test-config", "--r2-config", "none", "--dataset", "ds"]
        for command, expected, site in [(argv, 2, False), (["history", "--help"], 0, True)]:
            proc = subprocess.run([str(ROOT / "bin/keelstate"), *command], text=True,
                                  env=dict(os.environ, PYTHONPROFILEIMPORTTIME="1"), capture_output=True)
            self.assertEqual(proc.returncode, expected, proc.stderr)
            imports = {line.split("|")[-1].strip() for line in proc.stderr.splitlines()
                       if line.startswith("import time:")}
            self.assertIn("bot_ws_lib", imports)
            self.assertEqual("site" in imports, site)
            self.assertEqual("argparse" in imports, site)

    def test_lifecycle_fallback(self):
        for flag in ("-h", "--help", "--unknown", "--epoch", "--guard_mode", "--expect-epoch=bad",
                     "--guard-mode=invalid", "--reuse-if-owner=false", "--config"):
            self.assertIsNone(ctl._fast_parse(["promote", "--dataset", "ds", flag]))

    def test_session_worker_overlaps_mount_and_joins_on_failure(self):
        self.cold_session()
        started = threading.Event()
        release = threading.Event()
        workers = []

        def save(*args):
            workers.append(threading.current_thread())
            started.set()
            release.wait(3)

        def mount(*args, **kwargs):
            self.assertTrue(started.wait(1))
            release.set()
            raise RuntimeError("mount failed")

        self.store.last_replaced_rec = None
        with mock.patch.object(ws, "save_password_session", side_effect=save), \
                mock.patch.object(ctl, "_mount_internal", side_effect=mount):
            with self.assertRaisesRegex(RuntimeError, "mount failed"):
                ctl.cmd_promote(self.args, self.cfg, {})
        self.assertEqual(len(workers), 1)
        self.assertFalse(workers[0].is_alive())

    def test_volatile_atomic_update(self):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            path = os.path.join(root, "state.json")
            self.assertTrue(ws.is_tmpfs(root))
            with mock.patch.object(os, "fdatasync") as data_sync, mock.patch.object(os, "fsync") as sync:
                ws.write_json_atomic(path, {"watchdog_pid": 42}, fsync_file=False, fsync_dir=False)
                data_sync.assert_not_called()
                sync.assert_not_called()
            self.assertEqual(ws.read_json_safe(path), {"watchdog_pid": 42})

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = dict(registry_dir=tmp.name, mount_root=tmp.name, runtime_dir=tmp.name, host_id="a",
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
        salt, digest = ws.derive_pbkdf2_verifier("ds", "correct-password")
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
        self.store.get_owner.return_value = (dict(pitr_ring=False, pw_salt="salt", pw_verifier="legacy"), None)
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
                mock.patch.object(ws, "derive_pbkdf2_verifier", derive), \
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


class TransportTests(unittest.TestCase):
    def setUp(self):
        env = mock.patch.dict(os.environ, {k: "" for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY")})
        env.start()
        self.addCleanup(env.stop)
        self.requests = []
        requests = self.requests

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def log_message(self, *args):
                pass

            def do_GET(self):
                requests.append((self.client_address, self.path, self.headers))
                short = self.path.endswith("/short") and len(requests) == 1
                error = self.path.endswith("/error")
                self.send_response(403 if error else 200)
                self.send_header("ETag", "etag")
                self.send_header("Content-Length", "600" if error else "4")
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(b"x" * 600 if error else b"da" if short else b"data")
                if short:
                    self.close_connection = True

            do_HEAD = do_GET

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.client = ctl.s3_epoch.S3Client(f"http://127.0.0.1:{server.server_port}/base", "bucket", "ak", "sk")
        self.addCleanup(self.client.close)

    def test_reuse_head_signed_target_and_timeout(self):
        with mock.patch("ssl.create_default_context", side_effect=AssertionError):
            self.assertEqual(self.client.request("HEAD", "a b", query={"z": "/", "a": "+"}), (200, "etag", b""))
            self.assertEqual(self.client.request("GET", timeout_override=1), (200, "etag", b"data"))
            self.assertEqual(self.client._connection.sock.gettimeout(), 1)
            self.client.request("GET")
        self.assertEqual(self.client._connection.sock.gettimeout(), self.client.timeout)
        self.assertEqual(len({r[0] for r in self.requests}), 1)
        self.assertEqual(self.requests[0][1], "/base/bucket/a%20b?a=%2B&z=%2F")
        self.assertIn("Authorization", self.requests[0][2])

    def test_partial_read_reconnect_and_error_limit(self):
        with mock.patch("time.sleep"):
            self.assertEqual(self.client.request("GET", "short")[2], b"data")
        self.assertEqual(self.client.request_count, 2)
        self.assertEqual(self.client.bytes_transferred, 6)
        self.assertNotEqual(self.requests[0][0], self.requests[1][0])
        self.assertEqual(self.client.request("GET", "error"), (403, "etag", b"x" * 512))
        self.client.request("GET")
        self.assertNotEqual(self.requests[-1][0], self.requests[-2][0])

    def test_broken_put_is_not_replayed(self):
        self.client.request("HEAD")
        conn = self.client._connection
        with mock.patch.object(conn, "request", side_effect=BrokenPipeError) as send:
            with self.assertRaises(ctl.s3_epoch.S3RemoteTimeoutError):
                self.client.request("PUT", body=b"data")
            send.assert_called_once()
        self.assertIsNone(conn.sock)
        self.assertEqual(self.client.request("GET")[2], b"data")
        self.assertNotEqual(self.requests[0][0], self.requests[1][0])

    def test_cap_discards_socket(self):
        self.client.cap_tracker.max_bytes = 2
        with self.assertRaises(ctl.s3_epoch.S3RemoteTimeoutError):
            self.client.request("GET")
        self.assertEqual(self.client.bytes_transferred, 3)
        self.assertIsNone(self.client._connection)

    def test_patched_urlopen_and_proxy_fallback(self):
        with mock.patch("urllib.request.urlopen") as opener:
            opener.return_value.__enter__.return_value.read.return_value = b"ok"
            self.assertEqual(self.client.request("GET", "x")[2], b"ok")
            opener.assert_called_once()
        with mock.patch.dict(os.environ, {"https_proxy": "http://proxy.invalid", "no_proxy": "*"}), \
                mock.patch("urllib.request._opener", None), \
                mock.patch("urllib.request.OpenerDirector.open", side_effect=OSError) as fallback:
            with self.assertRaises(ctl.s3_epoch.S3RemoteTimeoutError):
                self.client.request("PUT")
            fallback.assert_called_once()
        self.assertEqual(self.requests, [])


class LedgerTests(unittest.TestCase):
    def test_nested_batch_normal_and_exception(self):
        usage = ctl.r2_usage
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as root, \
                    mock.patch.object(usage, "_write_ledger_atomic", wraps=usage._write_ledger_atomic) as write, \
                    mock.patch.object(os, "fsync", wraps=os.fsync) as sync:
                with self.assertRaisesRegex(ValueError, "stop") if fail else nullcontext():
                    with usage.batch_ledger(root):
                        for _ in range(5):
                            with usage.batch_ledger(root):
                                usage.record_ops(root, "a", {"class_b": 1})
                        write.assert_not_called()
                        if fail:
                            raise ValueError("stop")
                write.assert_called_once()
                self.assertEqual(sync.call_count, 2)
                self.assertEqual(usage.get_month_usage(root)["total"]["class_b"], 5)

    def test_budget_read_rollover_and_concurrent_update(self):
        usage = ctl.r2_usage
        with tempfile.TemporaryDirectory() as root:
            with usage.batch_ledger(root):
                usage.record_ops(root, "a", {"class_a": 2}, month="2026-12")
                t = threading.Thread(target=usage.record_ops, args=(root, "b", {"class_a": 3}, "2026-12"))
                t.start()
                t.join()
                usage.record_ops(root, "a", {"class_a": 1}, month="2027-01")
                state = usage.get_month_usage(root, "a", month="2026-12", hard_limit=5)
                self.assertEqual(state["budget_state"], "hard_limit")
                self.assertEqual(state["dataset"]["class_a"], 2)
                usage.record_ops(root, "b", {"class_a": 1}, month="2027-01")
            self.assertEqual(usage.get_month_usage(root, month="2027-01")["total"]["class_a"], 2)
            self.assertEqual(usage.get_month_usage(root, month="2026-12")["total"]["class_a"], 5)


class LogTests(unittest.TestCase):
    def test_large_log_tail_is_bounded_and_normalized(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "srv.log"
            with path.open("wb") as f:
                f.write(b"Invalid password Fenced")
                f.seek(32 * 1024 * 1024)
                f.write(b"\xff")
            self.assertFalse(ws.check_fenced_in_log(path))
            self.assertFalse(ws.check_invalid_password_in_log(path))
            with path.open("ab") as f:
                f.write(b"writer fenced" + b"\r\n" * 9000 + b"Invalid password" + b"\r\n" * 7000)
            with path.open("rb") as f, mock.patch("builtins.open") as op:
                reader = mock.Mock(wraps=f)
                op.return_value.__enter__.return_value = reader
                self.assertTrue(ws.check_fenced_in_log(path))
                self.assertTrue(ws.check_invalid_password_in_log(path))
                self.assertEqual(reader.read.call_args_list, [mock.call(65536)] * 2)


class FleetTests(unittest.TestCase):
    def test_takeover_requires_valid_preflight_epoch_without_status(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.json")
            config.write_text(json.dumps({"mount_root": root}))
            stub = Path(root, "ctl")
            stub.write_text("""#!/bin/bash
echo "$*" >> "$CALLS"
case "$1" in
    preflight) echo "$PREFLIGHT_JSON";;
    promote) echo '{"ok":true}';;
    *) exit 99;;
esac
""")
            stub.chmod(0o700)
            calls = Path(root, "calls")
            for ok, epoch, valid in [(True, 0, True), (True, 7, True), (False, 7, False),
                                     (1, 7, False), (True, -1, False), (True, True, False),
                                     (True, "7", False), (True, 1.5, False), (True, None, False)]:
                with self.subTest(ok=ok, epoch=epoch):
                    calls.write_text("")
                    env = dict(os.environ, KEELSTATE_CTL=str(stub), CALLS=str(calls),
                               PREFLIGHT_JSON=json.dumps({"r2_ok": ok, "r2_epoch": epoch}))
                    result = subprocess.run([ROOT / "fleet/keelstate-failover.sh", "promote",
                                             "--config", config, "--dataset", "ds"],
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0 if valid else 4, result.stderr)
                    commands = calls.read_text().splitlines()
                    self.assertEqual([line.split()[0] for line in commands],
                                     ["preflight", "promote"] if valid else ["preflight"])
                    if valid:
                        self.assertIn(f"--expect-epoch {epoch} ", commands[-1])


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
