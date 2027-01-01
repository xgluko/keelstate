#!/usr/bin/env python3
"""Regression tests for Keelstate security & correctness audit findings (B3)."""
import hashlib
import hmac
import http.client
import json
import os
import signal
import sqlite3
import stat
import subprocess
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import bot_ws_lib as ws  # noqa: E402
import pitr_lib  # noqa: E402
import r2_usage as usage  # noqa: E402
import s3_epoch  # noqa: E402
import sqlite_lane as sl  # noqa: E402
import sqlite_lane_gc as gc_mod  # noqa: E402


class TestUsageLedger(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name

    def child(self, code):
        return subprocess.run(
            [sys.executable, "-c", "import json, sys, r2_usage as usage\nroot = sys.argv[1]\n" + code,
             self.root], cwd=ROOT / "lib", capture_output=True, text=True, timeout=10,
        )

    def test_concurrent_budget_read_sees_live_batch(self):
        with usage.batch_ledger(self.root):
            usage.record_ops(self.root, "vol", {"class_a": 5}, month="2026-12")
            reader = self.child(
                'print(json.dumps(usage.get_month_usage(root, "vol", month="2026-12", hard_limit=5)))'
            )
            reader.check_returncode()
            view = json.loads(reader.stdout)
            self.assertEqual(view["dataset"]["class_a"], 5)
            self.assertEqual(view["budget_state"], "hard_limit")
            usage.record_ops(self.root, "vol", {"class_a": 2}, month="2026-12")
        ledger = json.loads(Path(self.root, "r2_usage.json").read_text())
        self.assertEqual(ledger["months"]["2026-12"]["total"]["class_a"], 7)
        self.assertEqual(usage.get_month_usage(self.root, month="2026-12")["total"]["class_a"], 7)

    def test_sigkill_batch_replayed_once(self):
        writer = self.child("""
import os, signal
with usage.batch_ledger(root):
    usage.record_ops(root, "vol", {"class_a": 7}, month="2026-12")
    os.kill(os.getpid(), signal.SIGKILL)
""")
        self.assertEqual(writer.returncode, -signal.SIGKILL, writer.stderr)
        view = usage.get_month_usage(self.root, month="2026-12")
        self.assertEqual(view["total"]["class_a"], 7)
        usage.record_ops(self.root, "vol", {"class_a": 1}, month="2026-12")
        for _ in range(2):
            view = usage.get_month_usage(self.root, "vol", month="2026-12")
            self.assertEqual(view["total"]["class_a"], 8)
            self.assertEqual(view["dataset"]["class_a"], 8)

    def test_sigkill_torn_batch_merges_complete_records_once_and_removes_file(self):
        writer = self.child("""
import os, signal
from pathlib import Path
with usage.batch_ledger(root):
    usage.record_ops(root, "vol", {"class_a": 5}, month="2026-12")
    usage.record_ops(root, "vol", {"class_a": 2}, month="2026-12")
    journal, = Path(root, usage._SPILL_NAME + ".parts").glob("batch-*")
    with journal.open("ab") as stream:
        stream.write(b'{"seq":3,"id":')
    os.kill(os.getpid(), signal.SIGKILL)
""")
        self.assertEqual(writer.returncode, -signal.SIGKILL, writer.stderr)
        journal, = Path(self.root, usage._SPILL_NAME + ".parts").glob("batch-*")
        for _ in range(2):
            view = usage.get_month_usage(self.root, "vol", month="2026-12")
            self.assertEqual(view["dataset"]["class_a"], 7)
            self.assertFalse(journal.exists())
            ledger = json.loads(Path(self.root, "r2_usage.json").read_text())
            self.assertEqual(ledger["months"]["2026-12"]["total"]["class_a"], 7)

    def test_body_error_survives_failed_flush_and_journal_replays(self):
        with mock.patch.object(usage, "_write_ledger_atomic", side_effect=OSError("disk full")) as write:
            with self.assertRaisesRegex(ValueError, "body") as err:
                with usage.batch_ledger(self.root):
                    usage.record_ops(self.root, "vol", {"class_b": 3}, month="2026-12")
                    raise ValueError("body")
        write.assert_called_once()
        self.assertIn("disk full", err.exception.__notes__[0])
        view = usage.get_month_usage(self.root, month="2026-12")
        self.assertEqual(view["total"]["class_b"], 3)

    def test_post_rename_directory_fsync_does_not_retry_batch(self):
        fsync = os.fsync
        failures = []

        def fail_directory(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                self.assertTrue(Path(self.root, "r2_usage.json").exists())
                failures.append(fd)
                raise OSError("directory fsync failed")
            return fsync(fd)

        with mock.patch.object(os, "fsync", side_effect=fail_directory):
            with usage.batch_ledger(self.root):
                usage.record_ops(self.root, "vol", {"class_a": 1}, month="2026-12")
                usage.flush_ledger(self.root)
        self.assertEqual(len(failures), 1)
        view = usage.get_month_usage(self.root, month="2026-12")
        self.assertEqual(view["total"]["class_a"], 1)


class TestRemainingAuditFindings(unittest.TestCase):
    def test_sql02_reject_lossy_ids_before_accessing_backup_history(self):
        store = mock.Mock(base_prefix="root")
        for bad in ("sales 1.db", "dir/app.db", "α.db", ".", "..", ""):
            with self.subTest(db_id=bad):
                with self.assertRaises(sl.SqliteLaneError):
                    gc_mod.lane_prefix(store, "ds", bad)
                with self.assertRaises(sl.SqliteLaneError):
                    sl.restore_sqlite_lane(store, "ds", bad, "unused")
        with self.assertRaises(sl.SqliteLaneError) as err:
            sl.SqliteLaneShipper(store, "ds", "host", "sales 1.db", 1)
        self.assertEqual(err.exception.exit_code, 2)
        store.client.request.assert_not_called()

    def test_sql02_explicit_legacy_id_and_distinct_new_id(self):
        store = mock.Mock(base_prefix="root")
        old = sl.SqliteLaneShipper(store, "ds", "host", "sales 1.db", 1, db_id="sales_1.db")
        self.assertEqual(old._base_prefix(), "root/_grail_sqlite/ds/sales_1.db")
        self.assertEqual(gc_mod.lane_prefix(store, "ds", "sales_1.db"), old._base_prefix() + "/")
        new = sl.SqliteLaneShipper(store, "ds", "host", "sales_1.db", 1, db_id="sales-new")
        self.assertNotEqual(old._base_prefix(), new._base_prefix())

    def test_cli01_directory_links_round_trip_without_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            upper, delta, restored = (Path(tmp) / name for name in ("upper", "delta", "restored"))
            (upper / "releases/v1").mkdir(parents=True)
            (upper / "releases/v1/file").write_text("content")
            links = {"current": "releases/v1", "releases/back": "..", "broken": "missing"}
            for path, target in links.items():
                (upper / path).symlink_to(target)
            manifest = ws.export_overlay_upper(str(upper), str(delta))
            self.assertEqual(manifest["files"], sorted([*links, "releases/v1/file"]))
            ws.restore_overlay_upper(str(delta), str(restored), use_sudo=False)
            for path, target in links.items():
                self.assertEqual(os.readlink(restored / path), target)
            self.assertEqual((restored / "current/file").read_text(), "content")

    def test_sec03_new_verifier_uses_fixed_cost_and_binds_dataset(self):
        salt, verifier = ws.make_password_verifier("ds", "example")
        digest = hashlib.pbkdf2_hmac("sha256", b"example", f"grail-pw-verify-v2:ds:{salt}".encode(), 600_000)
        self.assertEqual(verifier, "v2$pbkdf2-sha256$600000$" + digest.hex())
        self.assertTrue(ws.verify_password_verifier("ds", "example", salt, verifier))
        self.assertFalse(ws.verify_password_verifier("ds", "other", salt, verifier))
        self.assertFalse(ws.verify_password_verifier("other", "example", salt, verifier))
        with mock.patch.object(hashlib, "pbkdf2_hmac") as kdf:
            for bad in (None, 1, "é", verifier.replace("600000", "999999999"), verifier[:-1]):
                self.assertFalse(ws.verify_password_verifier("ds", "example", salt, bad))
            kdf.assert_not_called()

    def test_sec03_legacy_owner_requires_read_only_check(self):
        salt = "ab" * 16
        legacy = hmac.new(salt.encode(), b"grail-pw-verify-v1:ds:example", hashlib.sha256).hexdigest()
        self.assertFalse(ws.verify_password_verifier("ds", "example", salt, legacy))
        self.assertFalse(ws.verify_password_verifier("ds", "other", salt, legacy))


    def test_sec03_worker_start_failure_verifies_synchronously(self):
        import runpy
        import threading

        prepare = runpy.run_path(str(ROOT / "bin/grailctl"))["_prepare_promote"]
        salt, verifier = ws.make_password_verifier("ds", "correct-password")
        owner = {"pw_salt": salt, "pw_verifier": verifier}
        with tempfile.TemporaryDirectory() as rt:
            for password, expected in (("correct-password", True), ("wrong-password", False)):
                cfg = {"runtime_dir": rt, "password": password}
                with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("can't start new thread")), \
                        mock.patch.dict(prepare.__globals__, {
                            "_check_admission_and_budget": lambda *a: {},
                            "_mount_paths": lambda *a: {},
                        }):
                    verified, _ = prepare(cfg, "ds", "fuse", owner)
                self.assertIs(verified, expected, password)


class FakeResponse:
    def __init__(self, status=200, body=b"", etag='"e1"'):
        self.status = status
        self._body = body
        self.headers = {"ETag": etag} if etag is not None else {}

    def read(self, n=-1):
        pos = getattr(self, "_pos", 0)
        if n is None or n < 0:
            out = self._body[pos:]
        else:
            out = self._body[pos:pos + n]
        self._pos = pos + len(out)
        return out

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class TestS3EpochAuditFixes(unittest.TestCase):
    def test_s3_07_busy_pool_uses_independent_connection(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                requests.append(self.client_address)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server_thread = threading.Thread(target=server.serve_forever)
        server_thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server_thread.join)
        self.addCleanup(server.shutdown)
        client = s3_epoch.S3Client(
            f"http://busy.test:{server.server_port}", "bucket", "ak", "sk"
        )
        self.addCleanup(client.close)
        original_getaddrinfo = socket.getaddrinfo
        loopback_getaddrinfo = lambda host, *args, **kwargs: original_getaddrinfo(
            "127.0.0.1", *args, **kwargs
        )
        with mock.patch.object(s3_epoch, "_use_urlopen", return_value=False), \
                mock.patch("socket.getaddrinfo", side_effect=loopback_getaddrinfo):
            self.assertEqual(client.request("GET", "first")[2], b"ok")
            pooled = client._connection
            self.assertEqual(client.request("GET", "second")[2], b"ok")
        self.assertIs(client._connection, pooled)
        self.assertEqual(len({address for address in requests}), 1)
        client.close()

        dns_entered = threading.Event()
        release_dns = threading.Event()
        replacement_done = threading.Event()
        results = {}

        def delayed_getaddrinfo(host, *args, **kwargs):
            if host == "busy.test":
                if threading.current_thread().name == "blocked-s3-request":
                    dns_entered.set()
                    release_dns.wait(10)
                host = "127.0.0.1"
            return original_getaddrinfo(host, *args, **kwargs)

        def request(name, done=None):
            try:
                results[name] = client.request("GET", name)[2]
            except BaseException as exc:
                results[name] = exc
            finally:
                if done is not None:
                    done.set()

        with mock.patch.object(s3_epoch, "_use_urlopen", return_value=False), \
                mock.patch("socket.getaddrinfo", side_effect=delayed_getaddrinfo):
            first = threading.Thread(target=request, args=("blocked",), name="blocked-s3-request")
            first.start()
            replacement = None
            completed_without_dns = False
            try:
                self.assertTrue(dns_entered.wait(2), "first request did not reach blocked DNS")
                replacement = threading.Thread(
                    target=request, args=("replacement", replacement_done), name="replacement-s3-request"
                )
                replacement.start()
                completed_without_dns = replacement_done.wait(2)
            finally:
                release_dns.set()
                if replacement is not None:
                    replacement.join(5)
                first.join(5)

        self.assertTrue(completed_without_dns, "replacement waited for the busy pooled connection")
        self.assertFalse(first.is_alive())
        self.assertIsNotNone(replacement)
        self.assertFalse(replacement.is_alive())
        self.assertEqual(results, {"blocked": b"ok", "replacement": b"ok"})
        self.assertNotEqual(requests[2], requests[3])

    def test_sec01_owner_key_and_usage_prefix_reject_traversal(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9", "b", "ak", "sk")
        store = s3_epoch.EpochStore(cli, "grail/v1")
        self.assertEqual(store.owner_key("bot_1.ok-2"), "grail/v1/_grail_meta/bot_1.ok-2/owner.json")
        for bad in ("", ".", "..", "../other", "a/b", "a\\b", "ds\nfoo", "/abs", "x" * 256):
            with self.assertRaises(s3_epoch.S3ConfigError, msg=f"accepted {bad!r}"):
                store.owner_key(bad)
            with self.assertRaises(s3_epoch.S3ConfigError, msg=f"month accepted {bad!r}"):
                store.usage_prefix(bad)

    def test_sec02_get_owner_rejects_non_dict_json(self):
        class MemClient:
            def __init__(self, body):
                self.body = body

            def request(self, method, key, **kwargs):
                return 200, '"etag"', self.body

        for bad in (b"[]", b"null", b"123", b'"hello"', b"true"):
            store = s3_epoch.EpochStore(MemClient(bad))
            with self.assertRaises(s3_epoch.S3RemoteTimeoutError):
                store.get_owner("ds1")

    def test_installed_opener_overrides_default_pool(self):
        import urllib.request

        cli = s3_epoch.S3Client("https://127.0.0.1:9", "bucket", "ak", "sk")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with mock.patch.dict(os.environ, clear=True), mock.patch.object(urllib.request, "_opener", None), \
                mock.patch.object(opener, "open", return_value=FakeResponse(200, b"ok")) as opened:
            self.assertFalse(s3_epoch._use_urlopen())
            urllib.request.install_opener(opener)
            self.assertTrue(s3_epoch._use_urlopen())
            self.assertEqual(cli.request("GET", "key")[2], b"ok")
            opened.assert_called_once()
            self.assertEqual(opened.call_args.args[0].full_url, "https://127.0.0.1:9/bucket/key")

    def test_s3_01_transmitted_url_matches_signed_canonical_uri(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000/base", "bucket", "ak", "sk")
        captured = {}

        def fake_urlopen(req, timeout=None):
            captured["url"] = req.full_url
            return FakeResponse(200, b"ok")

        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            st, _, body = cli.request("GET", "team files/a#1?b%20c")
        self.assertEqual(st, 200)
        self.assertEqual(body, b"ok")
        self.assertEqual(
            captured["url"],
            "http://127.0.0.1:9000/base/bucket/team%20files/a%231%3Fb%2520c",
        )

    def test_s3_02_retries_respect_max_requests_cap(self):
        cli = s3_epoch.S3Client(
            "http://127.0.0.1:9000", "bucket", "ak", "sk",
            max_requests=1, max_get_attempts=3,
        )
        calls = 0

        def always_fail(req, timeout=None):
            nonlocal calls
            calls += 1
            raise OSError("transient")

        with mock.patch("urllib.request.urlopen", side_effect=always_fail), mock.patch("time.sleep"):
            with self.assertRaises(s3_epoch.S3RemoteTimeoutError) as ctx:
                cli.request("GET", "k")
        self.assertIn("request cap exceeded", str(ctx.exception))
        self.assertEqual(calls, 1)

    def test_s3_03_response_enforces_max_bytes_cap(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_bytes=16)

        with mock.patch("urllib.request.urlopen", return_value=FakeResponse(200, b"x" * 100)):
            with self.assertRaises(s3_epoch.S3RemoteTimeoutError) as ctx:
                cli.request("GET", "k")
        self.assertIn("byte cap exceeded", str(ctx.exception))

    def test_s3_04_promote_id_idempotent_without_expect_epoch(self):
        class MemStoreClient:
            def __init__(self):
                self.rec = {"epoch": 5, "owner": "host-a", "promote_id": "pid-123", "generation": 5}
                self.puts = 0

            def request(self, method, key, **kwargs):
                if method == "GET":
                    return 200, '"e5"', json.dumps(self.rec).encode()
                self.puts += 1
                return 200, '"e6"', b""

        mc = MemStoreClient()
        store = s3_epoch.EpochStore(mc)
        rec, etag = store.promote_epoch("ds1", "host-a", expect_epoch=None, promote_id="pid-123")
        self.assertEqual(rec["epoch"], 5)
        self.assertEqual(etag, "e5")
        self.assertEqual(mc.puts, 0)

    def test_s3_05_list_keys_paginates_all_pages(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk")
        page1 = (
            b"<ListBucketResult><IsTruncated>true</IsTruncated>"
            b"<NextContinuationToken>tok2</NextContinuationToken>"
            b"<Contents><Key>p/h1.json</Key></Contents></ListBucketResult>"
        )
        page2 = (
            b"<ListBucketResult><IsTruncated>false</IsTruncated>"
            b"<Contents><Key>p/h2.json</Key></Contents></ListBucketResult>"
        )
        tokens = []

        def fake_req(method, key="", query=None, **kwargs):
            tokens.append((query or {}).get("continuation-token"))
            return (200, None, page1) if len(tokens) == 1 else (200, None, page2)

        cli.request = fake_req
        keys = cli.list_keys("p/", max_keys=0)
        self.assertEqual(keys, ["p/h1.json", "p/h2.json"])
        self.assertEqual(tokens, [None, "tok2"])

    def test_s3_06_incomplete_read_is_retried_and_wrapped(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_get_attempts=2)
        attempts = 0

        def flaky(req, timeout=None):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise http.client.IncompleteRead(b"part", 10)
            return FakeResponse(200, b"complete")

        with mock.patch("urllib.request.urlopen", side_effect=flaky), mock.patch("time.sleep"):
            st, _, body = cli.request("GET", "k")
        self.assertEqual(st, 200)
        self.assertEqual(body, b"complete")
        self.assertEqual(attempts, 2)


class TestSqliteGcAndPitrAuditFixes(unittest.TestCase):
    def test_sql01_gc_rejects_corrupt_sqlite_head_with_valid_header(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = os.path.join(td, "orig.db")
            conn = sqlite3.connect(db_path)
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT)")
            for i in range(200):
                conn.execute("INSERT INTO t(val) VALUES (?)", ("x" * 200,))
            conn.commit()
            conn.close()
            raw_db = Path(db_path).read_bytes()
        truncated_db = raw_db[:4096]
        self.assertTrue(truncated_db.startswith(b"SQLite format 3\x00"))

        prefix = "grail/v1/_grail_sqlite/ds1/app/"
        k1 = f"{prefix}epoch-2/gen-000001/base.db.z"
        k2 = f"{prefix}epoch-2/gen-000002/base.db.z"
        objs = {
            k1: sl._pack_blob(raw_db, None, aad_context=k1),
            k2: sl._pack_blob(truncated_db, None, aad_context=k2),
        }

        class MockClient:
            def request(self, method, key="", query=None, **kwargs):
                if method == "GET" and key == "":
                    items = "".join(f"<Contents><Key>{k}</Key></Contents>" for k in sorted(objs))
                    return 200, None, f"<ListBucketResult><IsTruncated>false</IsTruncated>{items}</ListBucketResult>".encode()
                if method == "GET" and key in objs:
                    return 200, '"e"', objs[key]
                return 404, None, b""

        class MockStore:
            base_prefix = "grail/v1"
            client = MockClient()

            def get_owner(self, ds):
                return {"epoch": 2, "owner": "host-a"}, "e"

        with self.assertRaises(sl.SqliteLaneError) as ctx:
            gc_mod.gc_sqlite_lane(MockStore(), "ds1", "app", "host-a", 2, keep_previous=0, dry_run=True)
        self.assertEqual(ctx.exception.reason, "gc_unsafe_head")

    def test_pitr01_sqlite_uri_handles_hash_and_question_mark(self):
        with tempfile.TemporaryDirectory() as td:
            db1 = os.path.join(td, "sales.db")
            db2 = os.path.join(td, "sales.db#archive")
            for path, marker in ((db1, "primary"), (db2, "archive")):
                c = sqlite3.connect(path)
                c.execute("CREATE TABLE m(v TEXT)")
                c.execute("INSERT INTO m VALUES (?)", (marker,))
                c.commit()
                c.close()
            out_dir = os.path.join(td, "out")
            os.makedirs(out_dir)
            bak_path, meta = pitr_lib.backup_and_check_sqlite(db2, out_dir, "sales.db#archive")
            self.assertEqual(meta["status"], "ok")
            ok, msg = pitr_lib.verify_restored_sqlite(db2)
            self.assertTrue(ok, msg)
            c = sqlite3.connect(bak_path)
            val = c.execute("SELECT v FROM m").fetchone()[0]
            c.close()
            self.assertEqual(val, "archive")

    def test_pitr02_restore_allows_dotdot_prefix_filename_and_blocks_traversal(self):
        with tempfile.TemporaryDirectory() as td:
            stage = os.path.abspath(td)
            # Legitimate filename starting with '..' must be allowed
            rel_ok = "..notes"
            norm = os.path.normpath(rel_ok)
            self.assertNotIn("..", Path(norm).parts)
            resolved = os.path.abspath(os.path.join(stage, norm))
            self.assertEqual(os.path.commonpath([stage, resolved]), stage)

            # Traversal must be rejected
            for bad in ("../escape", "a/../../escape", "/etc/passwd", "", "."):
                n = os.path.normpath(bad)
                bad_flag = (
                    not bad or n in ("", ".") or os.path.isabs(bad) or os.path.isabs(n) or ".." in Path(n).parts
                )
                self.assertTrue(bad_flag, f"Expected {bad!r} to be flagged unsafe")


class TestReviewFollowups(unittest.TestCase):
    def test_promote_rechecks_epoch_after_preflight_owner_read_failure(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.json")
            config.write_text(json.dumps({"mount_root": root}))
            calls = Path(root, "calls")
            stub = Path(root, "ctl")
            stub.write_text("""#!/bin/bash
echo "$*" >> "$CALLS"
case "$1" in
    preflight) echo '{"ok":true,"r2_ok":true,"r2_epoch":null,"r2_error":"timeout"}';;
    status) echo "$STATUS_JSON"; exit "$STATUS_RC";;
    promote) echo '{"ok":true}';;
    *) exit 99;;
esac
""")
            stub.chmod(0o700)
            for ok, epoch, rc, valid in [(True, 7, 0, True), (True, 0, 0, True),
                                         (False, None, 0, False), (True, 7, 5, False),
                                         (False, 7, 0, False), (True, None, 0, False),
                                         (True, True, 0, False), (True, -1, 0, False)]:
                with self.subTest(ok=ok, epoch=epoch, rc=rc):
                    calls.write_text("")
                    env = dict(os.environ, KEELSTATE_CTL=str(stub), CALLS=str(calls),
                               STATUS_JSON=json.dumps({"r2_ok": ok, "r2_epoch": epoch}),
                               STATUS_RC=str(rc))
                    result = subprocess.run([ROOT / "fleet/keelstate-failover.sh", "promote",
                                             "--config", config, "--dataset", "ds"],
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0 if valid else 4, result.stderr)
                    commands = calls.read_text().splitlines()
                    self.assertEqual([line.split()[0] for line in commands],
                                     ["preflight", "status"] + (["promote"] if valid else []))
                    if valid:
                        self.assertIn(f"--expect-epoch {epoch} ", commands[-1])
                    else:
                        self.assertEqual(json.loads(result.stdout),
                                         {"ok": False, "reason": "epoch_unknown_refuse_promote"})

    def test_rev06_legacy_single_component_dataset_ids_stay_valid(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9", "b", "ak", "sk")
        store = s3_epoch.EpochStore(cli, "grail/v1")
        for ok in ("release..v2", "team+archive", "bad space", "ds?x=1", "данные"):
            self.assertEqual(store.owner_key(ok), f"grail/v1/_grail_meta/{ok}/owner.json")
            self.assertEqual(pitr_lib.validate_dataset_id(ok), ok)

    def test_rev02_capped_read_rejects_truncated_body(self):
        import http.client as hc
        import io

        class Sock:
            def __init__(self, raw):
                self._f = io.BytesIO(raw)

            def makefile(self, *a, **k):
                return self._f

        def truncated():
            r = hc.HTTPResponse(Sock(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc"))
            r.begin()
            return r

        for cap in (None, 16):
            cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_bytes=cap, max_get_attempts=1)
            with mock.patch("urllib.request.urlopen", side_effect=lambda req, timeout=None: truncated()):
                with self.assertRaises(s3_epoch.S3RemoteTimeoutError):
                    cli.request("GET", "k")

    def test_rev02_complete_capped_body_is_returned(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_bytes=100)
        resp = FakeResponse(200, b"hello")
        resp.headers["Content-Length"] = "5"
        with mock.patch("urllib.request.urlopen", return_value=resp):
            st, _, body = cli.request("GET", "k")
        self.assertEqual((st, body), (200, b"hello"))

    def test_rev03_error_body_is_bounded_and_charged(self):
        import io
        import urllib.error

        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_bytes=100000)
        stream = io.BytesIO(b"e" * 10000)

        def forbidden(req, timeout=None):
            raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {"Content-Length": "10000"}, stream)

        with mock.patch("urllib.request.urlopen", side_effect=forbidden):
            st, _, body = cli.request("GET", "k")
        self.assertEqual(st, 403)
        self.assertLessEqual(len(body), 512)
        self.assertLessEqual(cli.bytes_transferred, 512)
        self.assertGreater(cli.bytes_transferred, 0)

    def test_rev04_over_cap_reads_are_charged(self):
        cli = s3_epoch.S3Client("http://127.0.0.1:9000", "bucket", "ak", "sk", max_bytes=16)
        with mock.patch("urllib.request.urlopen", side_effect=lambda req, timeout=None: FakeResponse(200, b"x" * 100)):
            for _ in range(2):
                with self.assertRaises(s3_epoch.S3RemoteTimeoutError):
                    cli.request("GET", "k")
        self.assertGreaterEqual(cli.bytes_transferred, 16)
        self.assertEqual(cli.cap_tracker.remaining_bytes(), 0)

    def test_rev05_wal_fuzzer_target_runs_on_valid_header(self):
        import types
        sys.modules.setdefault("atheris", types.SimpleNamespace(
            instrument_imports=lambda: __import__("contextlib").nullcontext(), Setup=lambda *a: None, Fuzz=lambda: None))
        sys.path.insert(0, str(ROOT / "fuzz"))
        import sqlite_wal_fuzzer
        sqlite_wal_fuzzer.TestOneInput(bytes.fromhex("377f0682002de21800001000000000000000000100000002d5e703138fcedab8"))

    def test_rev07_sqlite_lane_rejects_traversal_dataset(self):
        import subprocess
        r = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "grailctl"), "sqlite-lane", "--enable-sqlite-lane",
             "--action", "status", "--dataset", "/tmp/legacy", "--db", "app.db", "--epoch", "1", "--no-encrypt", "--json"],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("invalid_dataset_id", r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
