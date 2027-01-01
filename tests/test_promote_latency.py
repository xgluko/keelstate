#!/usr/bin/env python3
"""Offline promote ordering, optional dependencies and lifecycle waits."""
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
                with self.assertRaisesRegex(ValueError, "stop") if fail else ctl.nullcontext():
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
