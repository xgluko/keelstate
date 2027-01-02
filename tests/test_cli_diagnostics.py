#!/usr/bin/env python3
"""CLI diagnostics: clear, actionable messages without exposing secrets."""
import base64
import contextlib
import http.server
import io
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import threading
import tomllib
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_pitr_controller_port as base

ctl = base.ctl
ws = ctl.lib
ctl._pitr_available()
pl = ctl.pitr_lib

SECRET = "dummy-secret-value-for-test"
NO_BUCKET = (
    '<?xml version="1.0" encoding="UTF-8"?>\n<Error>\n<Code>NoSuchBucket</Code>\n'
    '<Message>The specified bucket does not exist</Message>\n</Error>'
)
NO_CRYPTO = {"cryptography": None, "cryptography.hazmat": None,
             "cryptography.hazmat.primitives": None,
             "cryptography.hazmat.primitives.ciphers": None,
             "cryptography.hazmat.primitives.ciphers.aead": None}


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.requests.append(("GET", self.path))
        code = self.server.code
        if code == 404:
            body = b"<Error><Code>NoSuchKey</Code></Error>"
        elif code == 403:
            body = b"<Error><Code>AccessDenied</Code></Error>"
        elif code == 200:
            if self.path.split("?")[0].endswith("owner.json"):
                body = json.dumps({"owner": "host-a", "epoch": 1, "generation": 1}).encode()
            else:
                body = b"<ListBucketResult></ListBucketResult>"
        else:
            body = b"error"
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", '"test"')
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        self.server.requests.append(("PUT", self.path))
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.send_header("ETag", '"test"')
        self.end_headers()


class CLI(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ksdiag-", dir="/tmp")))
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.requests = []
        self.server.code = 404
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_server)
        self.config = self.tmp / "config.json"
        self.fake = self.tmp / "zerofs"
        self.set_log(NO_BUCKET)
        self.env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.tmp),
            "TMPDIR": str(self.tmp),
            "GRAIL_R2_CONFIG": "none",
            "AWS_ACCESS_KEY_ID": "dummy-access-for-test",
            "AWS_SECRET_ACCESS_KEY": SECRET,
            "ZEROFS_PASSWORD": "dummy-volume-password",
            "GRAIL_MASTER_KEY": base64.urlsafe_b64encode(b"a" * 32).decode(),
            "NO_PROXY": "127.0.0.1,localhost",
        }
        self.cfg = {
            "schema_version": 1,
            "host_id": "host-a",
            "registry_dir": str(self.tmp / "registry"),
            "runtime_dir": str(self.tmp / "runtime"),
            "mount_root": str(self.tmp / "mnt"),
            "zerofs_bin": str(self.fake),
            "guard_mode": "none",
            "r2": {"endpoint": f"http://127.0.0.1:{self.server.server_port}",
                   "bucket": "test-bucket", "prefix": "test", "allow_http": True},
            "datasets": [{"id": "vol", "pitr_enabled": True}],
        }

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def set_log(self, text):
        self.fake.write_text("#!/usr/bin/env python3\nimport sys\nprint(" + repr(text) + ", file=sys.stderr)\nsys.exit(1)\n")
        self.fake.chmod(0o755)

    def run_cli(self, command, *args, dataset="vol"):
        self.config.write_text(json.dumps(self.cfg))
        argv = [sys.executable, "-S", str(ROOT / "bin/grailctl"), command,
                "--config", str(self.config), "--json", *args]
        if dataset is not None:
            argv += ["--dataset", dataset]
        r = subprocess.run(argv, env=self.env, capture_output=True, text=True, timeout=30)
        output = r.stdout + r.stderr
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "ZEROFS_PASSWORD", "GRAIL_MASTER_KEY"):
            if self.env.get(key):
                self.assertNotIn(self.env[key], output)
        return r.returncode, json.loads(r.stdout), r.stderr

    def test_missing_bucket_message(self):
        if not Path("/dev/fuse").exists():
            self.skipTest("/dev/fuse required by promote precheck")
        rc, data, err = self.run_cli("promote")
        self.assertEqual(rc, 5, (data, err))
        self.assertEqual(data["reason"], "ro_password_check_failed")
        self.assertTrue(data["error"].startswith("bucket_missing:"))
        self.assertIn("test-bucket", data["error"])
        self.assertIn("preflight", data["error"])
        self.assertNotIn("<Code>", data["error"])
        self.assertFalse([r for r in self.server.requests if r[0] == "PUT" and "usage" not in r[1]])

    def test_status_default_and_strict(self):
        self.cfg["datasets"] = [{"id": "vol", "pitr_enabled": False}]
        rc, data, err = self.run_cli("status", "--fail-on-remote-error")
        self.assertEqual(rc, 0, (data, err))
        self.assertTrue(data["r2_ok"])
        self.assertNotIn("WARN status", err)

        self.server.code = 403
        rc, default, err = self.run_cli("status")
        self.assertEqual(rc, 0)
        self.assertFalse(default["r2_ok"])
        self.assertIn("WARN status", err)
        rc, strict, err = self.run_cli("status", "--fail-on-remote-error")
        self.assertEqual(rc, 3)
        self.assertEqual(strict["exit_code"], 3)
        self.assertFalse(strict["ok"])
        self.assertEqual(strict["r2_error"], default["r2_error"])

        del self.env["AWS_SECRET_ACCESS_KEY"]
        rc, data, err = self.run_cli("status")
        self.assertEqual(rc, 0)
        self.assertIn("not configured", err)
        rc, data, err = self.run_cli("status", "--fail-on-remote-error")
        self.assertEqual(rc, 3)

    def test_unknown_dataset_exit_matches_nested_code(self):
        for dataset in ("missing", "../bad"):
            with self.subTest(dataset=dataset):
                rc, data, err = self.run_cli("pitr-check", dataset=dataset)
                self.assertEqual(rc, 2, (data, err))
                if dataset == "missing":
                    self.assertEqual(data["exit_code"], 2)
                    self.assertEqual(data["datasets"][0]["exit_code"], 2)
                    self.assertEqual(data["reason"], "dataset_unknown")
        self.assertEqual(self.server.requests, [])

        workspace = Path(self.cfg["registry_dir"]) / "workspaces" / "removed"
        workspace.mkdir(parents=True, mode=0o700)
        Path(self.cfg["registry_dir"]).chmod(0o700)
        self.cfg["datasets"] = [{"id": "vol", "pitr_enabled": False}]
        rc, data, err = self.run_cli("pitr-check", dataset=None)
        self.assertEqual(rc, 2, (data, err))
        self.assertEqual(data["exit_code"], 2)

    def test_mixed_pitr_check_failures_keep_existing_priority(self):
        workspace = Path(self.cfg["registry_dir"]) / "workspaces" / "removed"
        workspace.mkdir(parents=True, mode=0o700)
        Path(self.cfg["registry_dir"]).chmod(0o700)
        self.server.code = 403
        rc, data, err = self.run_cli("pitr-check", dataset=None)
        self.assertEqual(rc, 6, (data, err))

    def test_ignored_pitr_config_warns_once_to_stderr(self):
        marker = "private-config-value-marker"
        for datasets in (
            [{"id": "vol", "pitr": {"enabled": True, "note": marker}}],
            {"vol": {"pitr": marker}},
        ):
            with self.subTest(kind=type(datasets).__name__):
                self.cfg["datasets"] = datasets
                self.cfg["pitr_enabled"] = True
                rc, data, err = self.run_cli("pitr-check", dataset=None)
                self.assertEqual(rc, 0, (data, err))
                self.assertEqual(err.count("WARN config"), 2, err)
                self.assertNotIn(marker, json.dumps(data) + err)
                self.assertIn("pitr_enabled", err)
                self.assertEqual(data["datasets"][0]["skipped"], "pitr_off")

    def test_correct_config_and_dataset_named_pitr_do_not_warn(self):
        self.cfg["datasets"] = {"pitr": {"pitr_enabled": False}}
        rc, data, err = self.run_cli("pitr-check", dataset="pitr")
        self.assertEqual(rc, 0, (data, err))
        self.assertNotIn("WARN config", err)

    def test_toml_config_warning(self):
        path = self.tmp / "config.toml"
        path.write_text('host_id = "host-a"\n[[datasets]]\nid = "vol"\npitr = true\n')
        r = subprocess.run([sys.executable, "-S", str(ROOT / "bin/grailctl"), "pitr-check",
                            "--config", str(path), "--dataset", "vol",
                            "--registry-dir", str(self.tmp / "reg"), "--json"],
                           env=self.env, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stderr.count("WARN config"), 1)
        json.loads(r.stdout)


class UnitDiagnostics(base.ControllerFixture):
    def probe(self, log):
        fake = Path(self.root) / "fake-zerofs"
        fake.write_text("#!/usr/bin/env python3\nimport sys\nprint(" + repr(log) + ", file=sys.stderr)\nsys.exit(1)\n")
        fake.chmod(0o755)
        self.cfg["secret_key"] = SECRET
        with mock.patch.object(ws, "write_zerofs_toml"):
            return ws.verify_zerofs_password_ro(str(fake), self.cfg, "s3://bucket/base", self.root, "test-password", timeout=5)

    def test_probe_missing_bucket_and_redaction(self):
        with self.assertRaises(ws.ROBucketMissingError):
            self.probe(NO_BUCKET + "\n" + SECRET)
        # A secret crossing the truncation boundary must be removed before cutting.
        suffix = "x" * 290
        with self.assertRaises(ws.ROPasswordCheckError) as cm:
            self.probe("prefix " * 20 + SECRET + suffix)
        self.assertNotIsInstance(cm.exception, ws.ROBucketMissingError)
        self.assertNotIn(SECRET[-10:], str(cm.exception))
        self.assertIn("...", str(cm.exception))
        with self.assertRaises(ws.InvalidPasswordError):
            self.probe("Invalid password")

    def test_promote_missing_bucket_does_not_change_owner(self):
        self.objects.data.pop(self.owner_key)
        before = self.store.get_owner("vol")[0]
        self.patch(ctl, "_prepare_promote", return_value=(False, None))
        self.objects.calls.clear()
        with mock.patch.object(ws, "verify_zerofs_password_ro",
                               side_effect=ws.ROBucketMissingError("bucket_missing: missing bucket")):
            with self.assertRaises(ctl.GrailError) as cm:
                ctl.cmd_promote(self.args, self.cfg, {"id": "vol"})
        self.assertEqual((cm.exception.exit_code, cm.exception.reason), (5, "ro_password_check_failed"))
        self.assertEqual(self.store.get_owner("vol")[0], before)
        self.assertFalse([c for c in self.objects.calls if c[0] != "GET"])
        with mock.patch.object(ws, "verify_zerofs_password_ro",
                               side_effect=ws.ROPasswordCheckError("timeout")):
            with self.assertRaises(ctl.GrailError) as cm:
                ctl.cmd_promote(self.args, self.cfg, {"id": "vol"})
        self.assertEqual((cm.exception.exit_code, cm.exception.reason), (5, "ro_password_check_failed"))

    def test_network_status_is_opt_in_strict(self):
        self.cfg["budget"] = dict(class_a_warn=100, class_a_hard_limit=200)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.cfg.update(s3_endpoint=f"http://127.0.0.1:{port}", access_key="dummy-access",
                        secret_key=SECRET, allow_http="true")
        client = ctl.s3_epoch.S3Client(
            endpoint=self.cfg["s3_endpoint"], bucket="bucket", region="auto",
            access_key="dummy-access", secret_key=SECRET)
        client.max_get_attempts = 1
        store = ctl.s3_epoch.EpochStore(client, "base")
        err = io.StringIO()
        with mock.patch.object(ctl, "_make_epoch_store", return_value=store), contextlib.redirect_stderr(err):
            args = ctl.build_parser().parse_args(["status", "--dataset", "vol"])
            self.assertEqual(ctl.cmd_status(args, self.cfg, {}), 0)
            self.assertTrue(self.emit.call_args.args[0]["ok"])
            args = ctl.build_parser().parse_args(["status", "--dataset", "vol", "--fail-on-remote-error"])
            self.assertEqual(ctl.cmd_status(args, self.cfg, {}), 5)
            data = self.emit.call_args.args[0]
            self.assertFalse(data["ok"])
            self.assertFalse(data["r2_ok"])
            self.assertEqual(data["exit_code"], 5)
        self.assertIn("WARN status", err.getvalue())
        self.assertNotIn(SECRET, err.getvalue())

    def test_strict_status_preserves_pitr_priority(self):
        self.cfg["budget"] = dict(class_a_warn=100, class_a_hard_limit=200)
        self.cfg["secret_key"] = ""
        args = ctl._fast_parse(["status", "--dataset", "vol", "--fail-on-remote-error"])
        self.assertTrue(args.fail_on_remote_error)
        health = dict(alert=True, reason="ring_epoch_ahead", message="ahead", exit_code=8)
        with mock.patch.object(ctl, "_check_pitr_epochs", return_value=health), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(ctl.cmd_status(args, self.cfg, {"pitr_enabled": True}), 8)

    def test_wrong_key_and_corruption_have_complete_message(self):
        blob = pl._encrypt_blob(b"a" * 32, b"private plaintext", b"aad")
        self.assertEqual(pl._decrypt_blob(b"a" * 32, blob, b"aad"), b"private plaintext")
        corrupted = bytearray(blob)
        corrupted[-1] ^= 1
        for key, data, aad in (
            (b"b" * 32, blob, b"aad"),
            (b"a" * 32, bytes(corrupted), b"aad"),
            (b"a" * 32, blob, b"other"),
        ):
            with self.assertRaises(pl.VerificationError) as cm:
                pl._decrypt_blob(key, data, aad)
            message = str(cm.exception)
            self.assertTrue(message.startswith("AES-256-GCM authentication failed: "))
            self.assertIn("GRAIL_MASTER_KEY may be incorrect", message)
            self.assertIn("corrupted", message)
            self.assertNotIn("private plaintext", message)
            self.assertNotIn("bbbb", message)

    def flush(self, missing=False, error=None):
        runtime = Path(self.root) / "zerofs.toml"
        runtime.write_text("")
        source = Path(self.root) / "source"
        source.mkdir(exist_ok=True)
        owner = self.store.get_owner("vol")[0]
        ws.write_json_atomic(str(self.path), {"status": "mounted", "epoch": owner["epoch"],
                                             "generation": owner.get("generation", 1),
                                             "cfg_path": str(runtime)})
        args = ctl.build_parser().parse_args(
            ["flush", "--dataset", "vol", "--skip-owner-update", "--pitr-source", str(source)])

        def snapshot(*a, **kw):
            if error:
                raise error
            pl._encrypt_blob(b"a" * 32, b"data", b"aad")
            return {"skipped": False}

        store = mock.Mock()
        store.snapshot.side_effect = snapshot
        err = io.StringIO()
        with contextlib.ExitStack() as stack:
            for obj, name, value in (
                (ctl, "_enforce_storage_binding", None),
                (ws, "pid_matches", True),
                (ws, "zerofs_flush", None),
                (ws.WorkspaceBinding, "check_runtime", None),
                (ctl, "_refuse_unmounted_snapshot_source", None),
                (ctl, "_same_flush_instance", True),
                (ctl, "_make_pitr_store", store),
                (ctl, "_merge_flush_state", None),
            ):
                stack.enter_context(mock.patch.object(obj, name, return_value=value))
            if missing:
                stack.enter_context(mock.patch.dict(sys.modules, NO_CRYPTO))
            stack.enter_context(contextlib.redirect_stderr(err))
            rc = ctl.cmd_flush(args, self.cfg, {"id": "vol", "pitr_enabled": True})
        return rc, self.emit.call_args.args[0], err.getvalue()

    def test_flush_missing_cryptography_reports_missing_snapshot(self):
        rc, data, err = self.flush(missing=True)
        self.assertEqual(rc, 0)
        self.assertTrue(data["ok"])
        self.assertFalse(data["pitr"]["ok"])
        self.assertEqual(data["pitr"]["reason"], "pitr_unavailable")
        self.assertEqual(data["pitr"]["exit_code"], 3)
        self.assertIn("PITR snapshot was not created", err)
        self.assertIn("cryptography>=51.0.1", data["pitr"]["error"])
        self.assertIn("data flush succeeded", err)

    def test_flush_other_snapshot_errors_remain_fail_open(self):
        self.cfg["secret_key"] = SECRET
        rc, data, err = self.flush(error=RuntimeError("other failure " + SECRET))
        self.assertEqual(rc, 0)
        self.assertFalse(data["pitr"]["ok"])
        self.assertNotIn("reason", data["pitr"])
        self.assertNotIn(SECRET, err)

    def test_flush_successful_snapshot_unchanged(self):
        rc, data, err = self.flush()
        self.assertEqual(rc, 0)
        self.assertTrue(data["pitr"]["ok"])


class DependencyDocs(unittest.TestCase):
    def test_cryptography_minimum_is_consistent(self):
        requirement = re.search(r"cryptography>=([0-9.]+)", (ROOT / "requirements.txt").read_text()).group(1)
        project = tomllib.loads((ROOT / "pyproject.toml").read_text())
        self.assertEqual(project["project"]["optional-dependencies"]["history"], [f"cryptography>={requirement}"])
        for name in ("README.md", "CONTRIBUTING.md", "docs/known-issues.md", "docs/examples.md",
                     "docs/troubleshooting.md", "lib/grailctl_cli.py", "lib/pitr_lib.py"):
            versions = re.findall(r"cryptography>=([0-9.]+)", (ROOT / name).read_text())
            self.assertTrue(versions, name)
            self.assertEqual(set(versions), {requirement}, name)


if __name__ == "__main__":
    unittest.main()
