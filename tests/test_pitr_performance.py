#!/usr/bin/env python3
"""Equivalence and compatibility tests for PITR performance optimizations."""
import concurrent.futures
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
from test_pitr_unit import MockS3Client  # noqa: E402


class RecordingS3(MockS3Client):
    def __init__(self):
        super().__init__()
        self.calls = []

    def request(self, method, key="", body=None, query=None, extra_headers=None):
        self.calls.append((method, key, dict(extra_headers or {})))
        return super().request(method, key, b"" if body is None else body, query=query, extra_headers=extra_headers)


class PitrPerformanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-perf-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.src = self.root / "src"
        self.src.mkdir()
        self.mock = RecordingS3()
        self.store = p.PitrStore(
            s3=p.MeteredS3(self.mock), base_prefix="test", dataset="ds",
            master_key="unit-test-master-key", host_id="host-a",
        )

    def populate(self):
        (self.src / "nested").mkdir()
        (self.src / "empty").write_bytes(b"")
        (self.src / "nested" / "small.txt").write_bytes(b"duplicate")
        (self.src / "duplicate.txt").write_bytes(b"duplicate")
        (self.src / "boundary").write_bytes(b"a" * p.DEFAULT_CHUNK_SIZE)
        (self.src / "multi").write_bytes(
            b"".join(hashlib.sha256(str(i).encode()).digest() * 2048 for i in range(36)) + b"tail"
        )
        db = sqlite3.connect(self.src / "nested" / "db.sqlite")
        try:
            db.execute("create table t(v text)")
            db.execute("insert into t values ('hello')")
            db.commit()
        finally:
            db.close()

    def manifest(self, result):
        return self.store.fetch_manifest(result["uberblock"])

    def test_parallel_and_serial_snapshots_have_same_content(self):
        self.populate()
        with mock.patch.object(p, "_compression_workers", return_value=1), \
             mock.patch.object(p, "_source_is_fuse", return_value=False):
            serial = self.store.snapshot(str(self.src), full=True)
        serial_manifest = self.manifest(serial)
        with mock.patch.object(p, "_compression_workers", return_value=4), \
             mock.patch.object(p, "_source_is_fuse", return_value=True):
            parallel = self.store.snapshot(str(self.src), full=True)
        parallel_manifest = self.manifest(parallel)

        def files(m):
            return [{k: v for k, v in f.items() if k != "chunks"} for f in m["files"]]

        self.assertEqual(files(serial_manifest), files(parallel_manifest))
        self.assertEqual(serial["uberblock"]["merkle_root"], parallel["uberblock"]["merkle_root"])
        for i, result in enumerate((serial, parallel)):
            txg = f"txg:{result['uberblock']['txg']}"
            dest = self.root / f"restore-{i}"
            self.assertTrue(self.store.restore(txg, verify_only=True)["verified"])
            self.assertTrue(self.store.show_snapshot(txg, verify_chunks=True)["chunk_verify"]["ok"])
            self.store.restore(txg, to_dir=str(dest))
            for f in self.src.rglob("*"):
                if f.is_file() and f.suffix != ".sqlite":
                    self.assertEqual((dest / f.relative_to(self.src)).read_bytes(), f.read_bytes())
            db = sqlite3.connect(dest / "nested" / "db.sqlite")
            try:
                self.assertEqual(db.execute("select v from t").fetchall(), [("hello",)])
            finally:
                db.close()

    def test_restore_reads_current_pack_once(self):
        (self.src / "a").write_bytes(b"same")
        (self.src / "b").write_bytes(b"same")
        result = self.store.snapshot(str(self.src))
        pack = result["uberblock"]["cas_root"]["pack_key"]
        for action in (
            lambda: self.store.restore("txg:1", verify_only=True),
            lambda: self.store.show_snapshot("txg:1", verify_chunks=True),
            lambda: self.store.restore("txg:1", to_dir=str(self.root / "out")),
        ):
            self.mock.calls.clear()
            action()
            gets = [c for c in self.mock.calls if c[0] == "GET" and c[1] == pack]
            self.assertEqual(len(gets), 1)
            self.assertFalse(gets[0][2])

        # Metadata-only listing still transfers just the manifest.
        self.mock.calls.clear()
        self.store.show_snapshot("txg:1", include_files=True)
        gets = [c for c in self.mock.calls if c[0] == "GET" and c[1] == pack]
        self.assertEqual(len(gets), 1)
        self.assertIn("Range", gets[0][2])

    def test_manifest_only_pack_keeps_range_read(self):
        (self.src / "a").write_bytes(b"a")
        (self.src / "b").write_bytes(b"b")
        self.store.snapshot(str(self.src))
        (self.src / "b").unlink()
        result = self.store.snapshot(str(self.src))
        cr = result["uberblock"]["cas_root"]
        self.assertEqual(cr["new_chunks"], 0)
        self.mock.calls.clear()
        verified = self.store.restore("txg:2", verify_only=True)
        self.assertTrue(verified["verified"])
        self.assertEqual(verified["packs_fetched"], 1)
        gets = [c for c in self.mock.calls if c[0] == "GET" and c[1] == cr["pack_key"]]
        self.assertEqual(len(gets), 1)
        self.assertIn("Range", gets[0][2])

        legacy = self.store.read_ring()[0]["entries"][0]
        legacy["cas_root"].pop("new_chunks")
        self.mock.calls.clear()
        cache = {}
        self.store.fetch_manifest(legacy, pack_cache=cache)
        self.assertEqual(cache, {})
        self.assertIn("Range", self.mock.calls[-1][2])

    def test_corruption_is_rejected(self):
        (self.src / "a").write_bytes(b"content" * 100)
        result = self.store.snapshot(str(self.src))
        key = result["uberblock"]["cas_root"]["pack_key"]
        original = self.mock.objects[key]["data"]
        for offset in (p.CHUNK_HDR_SIZE + 10, result["uberblock"]["cas_root"]["manifest_offset"] + 10):
            data = bytearray(original)
            data[offset] ^= 1
            self.mock.objects[key]["data"] = bytes(data)
            with self.assertRaises(p.VerificationError):
                self.store.restore("txg:1", verify_only=True)
            with self.assertRaises(p.VerificationError):
                self.store.show_snapshot("txg:1", verify_chunks=True)
            dest = self.root / "bad-restore"
            with self.assertRaises(p.VerificationError):
                self.store.restore("txg:1", to_dir=str(dest))
            self.assertFalse(dest.exists())
        self.mock.objects[key]["data"] = original[:20]
        with self.assertRaises(p.VerificationError):
            self.store.restore("txg:1", verify_only=True)

    def test_chunk_cache_checks_each_location(self):
        (self.src / "a").write_bytes(b"first")
        (self.src / "b").write_bytes(b"second")
        result = self.store.snapshot(str(self.src))
        ub = result["uberblock"]
        manifest = self.manifest(result)
        data = self.mock.objects[ub["cas_root"]["pack_key"]]["data"]
        a, b = manifest["files"]
        reader = p._ChunkReader(self.store.key)
        self.assertEqual(reader.read("pack", data, a["chunks"][0][2], a["chunks"][0][0]), b"first")
        self.assertEqual(reader.read("pack", data, a["chunks"][0][2], a["chunks"][0][0]), b"first")
        with self.assertRaises(p.VerificationError):
            reader.read("pack", data, b["chunks"][0][2], a["chunks"][0][0])
        with mock.patch.object(p, "DECODED_CHUNK_CACHE_BYTES", 0):
            small = p._ChunkReader(self.store.key)
            self.assertEqual(small.read("pack", data, a["chunks"][0][2], a["chunks"][0][0]), b"first")
            self.assertEqual(small.cache, {})

    def test_thread_start_failure_falls_back_to_serial(self):
        self.populate()
        with mock.patch.object(concurrent.futures.ThreadPoolExecutor, "submit", side_effect=RuntimeError("no threads")), \
             mock.patch.object(p, "_compression_workers", return_value=2), \
             mock.patch.object(p, "_source_is_fuse", return_value=True), \
             mock.patch.object(p, "_prefetch_small_file", wraps=p._prefetch_small_file):
            for i in range(128):
                (self.src / f"f{i}").write_bytes(b"x")
            result = self.store.snapshot(str(self.src))
        self.assertTrue(self.store.restore(f"txg:{result['uberblock']['txg']}", verify_only=True)["verified"])

    def test_missing_prefetched_file_fails_snapshot(self):
        for i in range(128):
            (self.src / f"f{i:03d}").write_bytes(b"x")
        original = p._prefetch_small_file

        def remove_one(path):
            if path.endswith("f003") and os.path.exists(path):
                os.unlink(path)
            return original(path)

        with mock.patch.object(p, "_source_is_fuse", return_value=True), \
             mock.patch.object(p, "_prefetch_small_file", side_effect=remove_one):
            with self.assertRaises(FileNotFoundError):
                self.store.snapshot(str(self.src))

    def test_sqlite_header_detection(self):
        path = self.src / "header"
        for data, expected in (
            (b"", False), (b"SQLite", False), (p.SQLITE_MAGIC, True),
            (p.SQLITE_MAGIC + b"more", True), (b"not a sqlite database", False),
        ):
            path.write_bytes(data)
            self.assertEqual(p.is_sqlite_file(str(path)), expected)
        self.assertFalse(p.is_sqlite_file(str(self.src / "missing")))

if __name__ == "__main__":
    unittest.main()
