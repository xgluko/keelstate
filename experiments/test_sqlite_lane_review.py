
#!/usr/bin/env python3
"""Regression tests for independent-review findings in the optional SQLite lane."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json
import os
import sqlite3
import struct
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path
from xml.sax.saxutils import escape

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "lib"))
import sqlite_lane as sl

PW = "review-test-password"


class FakeClient:
    def __init__(self):
        self.objects = {}
        self.fail = None

    def request(self, method, key="", body=b"", query=None, extra_headers=None):
        headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
        if self.fail:
            result = self.fail(method, key)
            if result is not None:
                return result
        if method == "GET" and not key:
            prefix = (query or {}).get("prefix", "")
            items = "".join(f"<Contents><Key>{escape(k)}</Key></Contents>"
                            for k in sorted(self.objects) if k.startswith(prefix))
            return 200, None, f"<ListBucketResult>{items}<IsTruncated>false</IsTruncated></ListBucketResult>".encode()
        if method == "GET":
            if key not in self.objects:
                return 404, None, b""
            return 200, "etag", self.objects[key]
        if method == "PUT":
            if headers.get("if-none-match") == "*" and key in self.objects:
                return 412, None, b"exists"
            self.objects[key] = bytes(body)
            return 200, "etag", b""
        if method == "DELETE":
            self.objects.pop(key, None)
            return 204, None, b""
        raise AssertionError(method)


class FakeStore:
    base_prefix = "test"

    def __init__(self):
        self.client = FakeClient()
        self.owner = {"owner": "host-a", "epoch": 1}

    def get_owner(self, dataset):
        return dict(self.owner), "etag"


class SimulatedCrash(BaseException):
    pass


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="grail-sql-review-")
        self.db = os.path.join(self.tmp.name, "source #?%.db")
        self.conn = sqlite3.connect(self.db)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA wal_autocheckpoint=0")
        self.conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        self.conn.commit()
        self.add(1)
        self.store = FakeStore()
        self.state = os.path.join(self.tmp.name, "state.json")
        self.key = sl._derive_key(PW, "ds")
        self.out = os.path.join(self.tmp.name, "out.db")

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def add(self, i, reset=False):
        if reset:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.conn.execute("INSERT OR REPLACE INTO t VALUES (?, ?)", (i, f"value-{i}"))
        self.conn.commit()

    def shipper(self, **kw):
        args = dict(db_id="db", password=PW, state_file=self.state)
        args.update(kw)
        return sl.SqliteLaneShipper(self.store, "ds", "host-a", self.db, 1, **args)

    def restore(self, password=PW):
        return sl.restore_sqlite_lane(self.store, "ds", "db", self.out, password=password)

    def rows(self, path=None):
        c = sqlite3.connect(path or self.out)
        try:
            return c.execute("SELECT id,v FROM t ORDER BY id").fetchall()
        finally:
            c.close()

    def source_rows(self):
        return self.conn.execute("SELECT id,v FROM t ORDER BY id").fetchall()

    def wal_keys(self):
        return sorted(k for k in self.store.client.objects if "/wal-" in k)

    def decode(self, k):
        raw = sl._unpack_blob(self.store.client.objects[k], self.key, k)
        n = struct.unpack(">I", raw[:4])[0]
        return json.loads(raw[4:4+n]), raw[4+n:4+n+32], raw[4+n+32:]

    def encode(self, k, meta, hdr, frames):
        m = json.dumps(meta).encode()
        self.store.client.objects[k] = sl._pack_blob(struct.pack(">I", len(m)) + m + hdr + frames, self.key, k)

    def seed_output(self):
        with open(self.out, "wb") as f:
            f.write(b"previous database")
        for suffix in ("-wal", "-shm", "-journal"):
            with open(self.out + suffix, "wb") as f:
                f.write(("previous" + suffix).encode())

    def assert_output_unchanged(self):
        with open(self.out, "rb") as f:
            self.assertEqual(f.read(), b"previous database")
        for suffix in ("-wal", "-shm", "-journal"):
            with open(self.out + suffix, "rb") as f:
                self.assertEqual(f.read(), ("previous" + suffix).encode())
        self.assertFalse([n for n in os.listdir(self.tmp.name) if n.startswith(".grail-sqlite-restore-")])

    def test_crash_before_final_state_never_reuses_generation(self):
        self.assertEqual(self.shipper().sync_once()["generation"], 1)
        self.add(2, reset=True)
        sh = self.shipper()
        save = sh._save_state

        def crash():
            if not sh.state.get("pending_base"):
                raise SimulatedCrash()
            save()

        with mock.patch.object(sh, "_save_state", side_effect=crash):
            with self.assertRaises(SimulatedCrash):
                sh.sync_once()
        old = dict(self.store.client.objects)
        self.add(3, reset=True)
        result = self.shipper().sync_once()
        self.assertGreater(result["generation"], 2)
        for k, v in old.items():
            self.assertEqual(self.store.client.objects[k], v)
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_crash_with_base_only_resumes_new_generation(self):
        self.shipper().sync_once()
        self.add(2, reset=True)
        sh = self.shipper()
        original = sh._put_object

        def crash(key, data, **kw):
            if "/wal-" in key:
                raise SimulatedCrash()
            return original(key, data, **kw)

        with mock.patch.object(sh, "_put_object", side_effect=crash):
            with self.assertRaises(SimulatedCrash):
                sh.sync_once()
        # Even if the WAL itself is unchanged, the interrupted generation is not reused.
        result = self.shipper().sync_once()
        self.assertEqual(result["generation"], 3)
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_conditional_base_write_skips_existing_generation(self):
        self.shipper().sync_once()
        state1 = Path(self.state).read_text()
        self.add(2, reset=True)
        self.shipper().sync_once()
        existing = dict(self.store.client.objects)
        with open(self.state, "w") as f:
            f.write(state1)
        self.add(3, reset=True)
        r = self.shipper().sync_once()
        self.assertEqual(r["generation"], 3)
        for k, v in existing.items():
            self.assertEqual(self.store.client.objects[k], v)
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_snapshot_pairs_wal_with_pinned_database(self):
        sh = self.shipper()
        original = sl._parse_wal_bytes
        calls = [0]

        def concurrent(data):
            calls[0] += 1
            if calls[0] == 2:
                # The writer lock has been released, but the read snapshot remains pinned.
                self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                self.add(2)
            return original(data)

        with mock.patch.object(sl, "_parse_wal_bytes", side_effect=concurrent):
            sh.sync_once()
        self.restore()
        self.assertEqual(self.rows(), [(1, "value-1")])
        sh.sync_once()
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_locked_source_fails_without_uploading(self):
        sh = self.shipper()
        with mock.patch.object(sl.sqlite3, "connect", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(sl.SqliteLaneError) as cm:
                sh.sync_once()
        self.assertEqual(cm.exception.reason, "snapshot_inconsistent")
        self.assertEqual(self.store.client.objects, {})

    def test_closed_wal_database_and_rollback_database(self):
        self.conn.close()
        sh = self.shipper()
        sh.sync_once()
        self.restore()
        self.assertEqual(self.rows(), [(1, "value-1")])
        self.assertEqual(sh.sync_once()["puts"], 0)

        rb = os.path.join(self.tmp.name, "rollback.db")
        c = sqlite3.connect(rb)
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        c.execute("INSERT INTO t VALUES (1, 'rollback')")
        c.commit()
        c.close()
        sh2 = sl.SqliteLaneShipper(self.store, "ds", "host-a", rb, 1, db_id="rollback", password=PW)
        sh2.sync_once()
        out = os.path.join(self.tmp.name, "rollback-out.db")
        sl.restore_sqlite_lane(self.store, "ds", "rollback", out, password=PW)
        self.assertEqual(self.rows(out), [(1, "rollback")])
        self.conn = sqlite3.connect(self.db)

    def test_mixed_truncated_and_corrupt_wal_rejected(self):
        self.shipper().sync_once()
        self.add(2)
        self.shipper().sync_once()
        keys = self.wal_keys()
        self.assertEqual(len(keys), 2)
        k = keys[-1]
        original = self.store.client.objects[k]
        meta, hdr, frames = self.decode(k)

        def different_header():
            h = bytearray(hdr)
            struct.pack_into(">I", h, 16, meta["salt1"] ^ 1)
            h[24:32] = struct.pack(">II", *sl._wal_checksum(bytes(h[:24]), 0, 0, struct.unpack(">I", h[:4])[0] == sl.WAL_MAGIC_BE))
            m = dict(meta, salt1=meta["salt1"] ^ 1)
            self.encode(k, m, bytes(h), frames)

        def bad_checksum():
            f = bytearray(frames)
            f[-1] ^= 1
            self.encode(k, meta, hdr, bytes(f))

        cases = {
            "mixed": different_header,
            "truncated": lambda: self.encode(k, meta, hdr, frames[:-1]),
            "checksum": bad_checksum,
            "metadata": lambda: self.encode(k, dict(meta, generation=99), hdr, frames),
            "short": lambda: self.store.client.objects.__setitem__(k, sl._pack_blob(b"x", self.key, k)),
        }
        self.seed_output()
        for name, mutate in cases.items():
            with self.subTest(name=name):
                self.store.client.objects[k] = original
                mutate()
                with self.assertRaises(sl.SqliteLaneError):
                    self.restore()
                self.assert_output_unchanged()
        self.store.client.objects[k] = original
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_checkpoint_mismatch_is_error(self):
        self.shipper().sync_once()
        self.seed_output()
        real_connect = sqlite3.connect

        class Wrapper:
            def __init__(self, c):
                self.c = c
            def execute(self, sql, *a):
                if "wal_checkpoint(FULL)" in sql:
                    cur = mock.Mock()
                    cur.fetchone.return_value = (0, 0, 0)
                    return cur
                return self.c.execute(sql, *a)
            def close(self):
                self.c.close()

        with mock.patch.object(sl.sqlite3, "connect", side_effect=lambda *a, **kw: Wrapper(real_connect(*a, **kw))):
            with self.assertRaises(sl.SqliteLaneError) as cm:
                self.restore()
        self.assertEqual(cm.exception.reason, "corrupt_wal")
        self.assert_output_unchanged()

    def test_fetch_failure_preserves_destination(self):
        self.shipper().sync_once()
        self.seed_output()
        self.store.client.fail = lambda method, key: (503, None, b"") if method == "GET" and "/wal-" in key else None
        with self.assertRaises(sl.SqliteLaneError):
            self.restore()
        self.assert_output_unchanged()

    def test_publish_failure_restores_destination_sidecars(self):
        self.shipper().sync_once()
        self.seed_output()
        real = os.replace

        def replace(a, b):
            if str(a).endswith("/restored.db") and b == self.out:
                raise OSError("simulated publish failure")
            return real(a, b)

        with mock.patch.object(sl.os, "replace", side_effect=replace):
            with self.assertRaises(OSError):
                self.restore()
        self.assert_output_unchanged()

    def test_encryption_fails_closed(self):
        for pw in (None, ""):
            sh = self.shipper(password=pw)
            with self.assertRaises(sl.SqliteLaneError) as cm:
                sh.sync_once()
            self.assertEqual(cm.exception.reason, "encryption_required")
        self.assertEqual(self.store.client.objects, {})

        sh = self.shipper()
        sh.sync_once()
        keys = list(self.store.client.objects)
        for k in keys:
            original = self.store.client.objects[k]
            plain = sl._unpack_blob(original, self.key, k)
            self.store.client.objects[k] = sl._pack_blob(plain, None)
            with self.assertRaises(sl.SqliteLaneError) as cm:
                self.restore()
            self.assertEqual(cm.exception.reason, "unencrypted_object")
            self.store.client.objects[k] = original

        plain_db = self.shipper(db_id="plain", password=None, encrypt=False, state_file=None)
        plain_db.sync_once()
        out = os.path.join(self.tmp.name, "plain.db")
        sl.restore_sqlite_lane(self.store, "ds", "plain", out)
        self.assertEqual(self.rows(out), self.source_rows())


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
