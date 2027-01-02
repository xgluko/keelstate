#!/usr/bin/env python3
"""verify-only hashes non-SQLite files without writing temp copies, keeping every integrity check."""
import hashlib
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "experiments"))
import _proc  # noqa: E402
_proc.install()
import pitr_lib as p  # noqa: E402
from test_pitr_performance import RecordingS3  # noqa: E402


class VerifyOnlyStreamTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-verify-stream-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.src = self.root / "src"
        self.src.mkdir()
        self.mock = RecordingS3()
        self.store = p.PitrStore(
            s3=p.MeteredS3(self.mock), base_prefix="test", dataset="ds",
            master_key="unit-test-master-key", host_id="host-a",
        )
        for i in range(40):
            d = self.src / f"d{i % 4}"
            d.mkdir(exist_ok=True)
            (d / f"f{i:03d}").write_bytes(b"" if i == 0 else f"content {i}".encode() * (1 + i % 7))

    def add_sqlite(self, corrupt=False):
        db = self.src / "data.sqlite"
        c = sqlite3.connect(db)
        c.execute("create table t(id integer primary key, v blob)")
        c.executemany("insert into t(v) values (?)", [(os.urandom(200),) for _ in range(300)])
        c.commit()
        c.close()
        if corrupt:
            data = bytearray(db.read_bytes())
            # Damage a b-tree page past the header so the file stays a SQLite database
            # whose integrity_check fails.
            page = 4096
            for off in range(2 * page, min(len(data), 3 * page)):
                data[off] ^= 0xFF
            db.write_bytes(bytes(data))
        return db

    def verify_temp_writes(self, **kw):
        opened = []
        self.made = []
        real_open = open
        real_mkdtemp = tempfile.mkdtemp

        def tracked_mkdtemp(*a, **k):
            d = real_mkdtemp(*a, **k)
            if "keelstate-verify-" in os.path.basename(d):
                self.made.append(d)
            return d

        self.mkdtemp_patch = mock.patch.object(p.tempfile, "mkdtemp", side_effect=tracked_mkdtemp)
        self.mkdtemp_patch.start()
        self.addCleanup(self.mkdtemp_patch.stop)

        def tracked_open(path, mode="r", *a, **k):
            if "w" in str(mode) and "keelstate-verify-" in str(path):
                opened.append(os.path.basename(str(path)))
            return real_open(path, mode, *a, **k)

        try:
            with mock.patch("builtins.open", side_effect=tracked_open):
                res = self.store.restore("latest", verify_only=True, **kw)
        finally:
            self.mkdtemp_patch.stop()
        self.made = [d for d in self.made if os.path.exists(d)]
        return res, opened

    def test_verify_only_writes_no_temp_copy_of_regular_files(self):
        self.store.snapshot(str(self.src))
        res, opened = self.verify_temp_writes()
        self.assertTrue(res["verified"])
        self.assertEqual(res["files_verified"], 40)
        self.assertEqual(opened, [])
        self.assertEqual(self.made, [])

    def test_verify_only_still_materializes_and_checks_sqlite(self):
        self.add_sqlite()
        self.store.snapshot(str(self.src))
        res, opened = self.verify_temp_writes()
        self.assertTrue(res["verified"])
        self.assertEqual(opened, ["data.sqlite"])
        self.assertEqual([x["path"] for x in res["sqlite_verified"]], ["data.sqlite"])

    def test_verify_only_fails_when_sqlite_integrity_check_fails(self):
        self.add_sqlite()
        self.store.snapshot(str(self.src))
        with mock.patch.object(p, "verify_restored_sqlite", return_value=(False, "malformed")) as chk:
            with self.assertRaises(p.VerificationError):
                self.store.restore("latest", verify_only=True)
        self.assertEqual(chk.call_count, 1)
        self.assertIn("keelstate-verify-", chk.call_args[0][0])

    def test_verify_only_detects_chunk_corruption(self):
        result = self.store.snapshot(str(self.src))
        m = self.store.fetch_manifest(result["uberblock"])
        chunk = next(c for fe in m["files"] for c in fe["chunks"] if c[4] > 0)
        key = m["referenced_packs"][chunk[1]]
        data = bytearray(self.mock.objects[key]["data"])
        data[chunk[2] + p.CHUNK_HDR_SIZE + p.NONCE_SIZE] ^= 1
        self.mock.objects[key]["data"] = bytes(data)
        with self.assertRaises(p.VerificationError):
            self.store.restore("latest", verify_only=True)

    def test_verify_only_detects_wrong_file_size(self):
        result = self.store.snapshot(str(self.src))
        ub = result["uberblock"]
        real = self.store._fetch_full_manifest

        def bad_manifest(u, cache):
            m = real(u, cache)
            m["files"][5]["size"] = int(m["files"][5]["size"]) + 1
            return m

        with mock.patch.object(self.store, "_fetch_full_manifest", side_effect=bad_manifest):
            with self.assertRaisesRegex(p.VerificationError, "verification failed"):
                self.store.restore("latest", verify_only=True)

    def test_verify_only_rejects_unsafe_paths(self):
        self.store.snapshot(str(self.src))
        real = self.store._fetch_full_manifest

        def bad_manifest(u, cache):
            m = real(u, cache)
            m["files"][3]["path"] = "../escape-t99-unique"
            return m

        with mock.patch.object(self.store, "_fetch_full_manifest", side_effect=bad_manifest):
            with self.assertRaises(p.VerificationError):
                self.store.restore("latest", verify_only=True)
        self.assertFalse((Path(tempfile.gettempdir()) / "escape-t99-unique").exists())

    def test_restore_still_writes_every_file(self):
        self.add_sqlite()
        self.store.snapshot(str(self.src))
        dest = self.root / "out"
        self.store.restore("latest", to_dir=str(dest))
        for f in self.src.rglob("*"):
            if f.is_file():
                if f.name != "data.sqlite":
                    self.assertEqual((dest / f.relative_to(self.src)).read_bytes(), f.read_bytes())
        self.assertTrue((dest / "data.sqlite").is_file())
        c = sqlite3.connect(dest / "data.sqlite")
        self.assertEqual(c.execute("select count(*) from t").fetchone()[0], 300)
        self.assertEqual(c.execute("pragma integrity_check").fetchone()[0], "ok")
        c.close()

    def patched_manifest(self, mutate):
        real = self.store._fetch_full_manifest

        def bad(u, cache):
            m = real(u, cache)
            mutate(m)
            return m
        return mock.patch.object(self.store, "_fetch_full_manifest", side_effect=bad)

    def assert_verify_fails(self, mutate, message):
        with self.patched_manifest(mutate):
            with self.assertRaisesRegex(p.VerificationError, message):
                self.store.restore("latest", verify_only=True)

    def test_verify_only_rejects_file_as_ancestor_in_both_orders(self):
        self.store.snapshot(str(self.src))
        for order in (("d0", "d0/child"), ("d0/child", "d0")):
            def mutate(m, order=order):
                a = dict(m["files"][0])
                b = dict(m["files"][0])
                a["path"], b["path"] = order
                m["files"] = [a, b] + [f for f in m["files"] if f["path"] not in ("d0",)]
            with self.subTest(order=order):
                self.assert_verify_fails(mutate, "inside another file|directory of another file")

    def test_verify_only_rejects_duplicate_paths(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"].append(dict(m["files"][2]))
        self.assert_verify_fails(mutate, "Duplicate path")

    def test_verify_only_rejects_malformed_mode(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][4]["mode"] = "not-a-mode"
        with self.patched_manifest(mutate):
            with self.assertRaises(ValueError):
                self.store.restore("latest", verify_only=True)

    def test_verify_only_rejects_wrong_file_sha256(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][6]["sha256"] = "0" * 64
        self.assert_verify_fails(mutate, "verification failed")

    def test_verify_only_multi_chunk_file_matches_content(self):
        big = self.src / "big.bin"
        big.write_bytes(b"".join(hashlib.sha256(str(i).encode()).digest() * 2048 for i in range(120)))
        self.store.snapshot(str(self.src))
        res, opened = self.verify_temp_writes()
        self.assertTrue(res["verified"])
        self.assertEqual(opened, [])
        def mutate(m):
            for f in m["files"]:
                if f["path"] == "big.bin":
                    self.assertGreater(len(f["chunks"]), 1)
                    f["sha256"] = "f" * 64
        self.assert_verify_fails(mutate, "verification failed")

    def test_verify_temp_dir_removed_after_failure(self):
        self.store.snapshot(str(self.src))
        made = []
        real_mkdtemp = tempfile.mkdtemp

        def tracked(*a, **k):
            d = real_mkdtemp(*a, **k)
            made.append(d)
            return d

        def mutate(m):
            m["files"][6]["sha256"] = "0" * 64
        with mock.patch.object(p.tempfile, "mkdtemp", side_effect=tracked), self.patched_manifest(mutate):
            with self.assertRaises(p.VerificationError):
                self.store.restore("latest", verify_only=True)
        self.assertTrue(made)
        self.assertFalse([d for d in made if os.path.exists(d)])

    def test_verify_only_rejects_too_long_component(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][1]["path"] = "d0/" + "x" * 300
        self.assert_verify_fails(mutate, "too long")

    def test_verify_only_rejects_non_integer_mtime(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][1]["mtime_ns"] = "yesterday"
        with self.patched_manifest(mutate):
            with self.assertRaises(TypeError):
                self.store.restore("latest", verify_only=True)

    def test_verify_temp_dir_with_sqlite_removed_after_failure(self):
        self.add_sqlite()
        self.store.snapshot(str(self.src))
        made = []
        real_mkdtemp = tempfile.mkdtemp
        def tracked(*a, **k):
            d = real_mkdtemp(*a, **k)
            made.append(d)
            return d
        with mock.patch.object(p.tempfile, "mkdtemp", side_effect=tracked), \
                mock.patch.object(p, "verify_restored_sqlite", return_value=(False, "malformed")):
            with self.assertRaisesRegex(p.VerificationError, "integrity_check"):
                self.store.restore("latest", verify_only=True)
        self.assertTrue(made)
        self.assertFalse([d for d in made if os.path.exists(d)])

    def test_verify_only_rejects_too_long_full_path(self):
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][1]["path"] = "/".join(["d" * 200] * 25) + "/f"
        self.assert_verify_fails(mutate, "too long")

    def test_verify_only_accepts_timestamps_restore_accepts(self):
        # os.utime(ns=...) accepts values beyond the signed 64-bit nanosecond range
        # on this platform, so verify-only must not reject them either.
        self.store.snapshot(str(self.src))
        def mutate(m):
            m["files"][1]["mtime_ns"] = 2**70
        with self.patched_manifest(mutate):
            self.assertTrue(self.store.restore("latest", verify_only=True)["verified"])

    def test_verify_only_rejects_timestamp_overflow_like_restore(self):
        self.store.snapshot(str(self.src))
        for value in (2**100, -(2**100), 2**200):
            def mutate(m, value=value):
                m["files"][1]["mtime_ns"] = value
            with self.subTest(value=value), self.patched_manifest(mutate):
                with self.assertRaises(OverflowError):
                    self.store.restore("latest", verify_only=True)
                with self.assertRaises(OverflowError):
                    self.store.restore("latest", to_dir=str(self.root / "overflow"))
    def test_verify_only_indeterminate_name_max_does_not_reject(self):
        self.store.snapshot(str(self.src))
        with mock.patch.object(p.os, "pathconf", return_value=-1):
            self.assertTrue(self.store.restore("latest", verify_only=True)["verified"])


if __name__ == "__main__":
    unittest.main()
