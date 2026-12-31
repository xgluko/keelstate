#!/usr/bin/env python3
"""Comprehensive unit & adversarial tests for Keelstate PITR (pitr_lib.py)."""

from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import datetime
import hashlib
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "lib")))
import pitr_lib


class MockS3Client:
    """In-memory S3/R2 simulator supporting If-Match, If-None-Match, Range, ListObjectsV2, LastModified."""

    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}
        self.etag_seq = 0

    def _next_etag(self) -> str:
        self.etag_seq += 1
        return f'"etag-{self.etag_seq}"'

    def request(self, method: str, key: str = "", body: bytes = b"", query=None, extra_headers=None):
        headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
        query = query or {}
        if method == "GET" and query.get("list-type") == "2":
            pfx = query.get("prefix", "")
            root = ET.Element("ListBucketResult")
            ET.SubElement(root, "IsTruncated").text = "false"
            for k in sorted(self.objects):
                if k.startswith(pfx):
                    obj = self.objects[k]
                    c = ET.SubElement(root, "Contents")
                    ET.SubElement(c, "Key").text = k
                    ET.SubElement(c, "Size").text = str(len(obj["data"]))
                    ET.SubElement(c, "LastModified").text = pitr_lib.format_rfc3339(obj["last_modified"])
                    ET.SubElement(c, "ETag").text = obj["etag"]
            return 200, None, ET.tostring(root, encoding="utf-8")

        if method == "GET":
            if key not in self.objects:
                return 404, None, b"NoSuchKey"
            obj = self.objects[key]
            data = obj["data"]
            if "range" in headers and headers["range"].startswith("bytes="):
                s_str, e_str = headers["range"][6:].split("-", 1)
                start = int(s_str)
                end = int(e_str) if e_str else len(data) - 1
                return 206, obj["etag"], data[start : end + 1]
            return 200, obj["etag"], data

        if method == "PUT":
            exists = key in self.objects
            if headers.get("if-none-match") == "*" and exists:
                return 412, self.objects[key]["etag"], b"PreconditionFailed"
            if "if-match" in headers:
                if not exists or self.objects[key]["etag"] != headers["if-match"]:
                    return 412, (self.objects[key]["etag"] if exists else None), b"PreconditionFailed"
            etag = self._next_etag()
            self.objects[key] = {
                "data": bytes(body),
                "etag": etag,
                "last_modified": pitr_lib.now_utc(),
            }
            return 200, etag, b""

        if method == "DELETE":
            self.objects.pop(key, None)
            return 204, None, b""

        return 400, None, b"BadRequest"


class MockEpochStore:
    def __init__(self, epoch: int = 1, owner: str = "host-a") -> None:
        self.epoch = epoch
        self.owner = owner

    def get_owner(self, dataset: str):
        return {"dataset": dataset, "epoch": self.epoch, "owner": self.owner}, '"owner-etag"'


def make_wal_sqlite(path: str, rows: int = 200) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY, val TEXT)")
    conn.executemany("INSERT OR REPLACE INTO kv VALUES (?, ?)", [(i, f"payload-{i}-" + ("x" * 200)) for i in range(rows)])
    conn.commit()
    conn.close()


class TestPitrUnit(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = _proc.mkdtemp(prefix="pitr-unit-")
        self.ws = os.path.join(self.tmp, "workspace")
        os.makedirs(self.ws)
        self.mock_s3 = MockS3Client()
        self.s3 = pitr_lib.MeteredS3(self.mock_s3)
        self.epoch_store = MockEpochStore(epoch=3, owner="host-a")
        self.store = pitr_lib.PitrStore(
            s3=self.s3,
            base_prefix="grail/v1",
            dataset="bot-test",
            master_key="unit-test-master-key-not-a-secret",
            host_id="host-a",
            epoch_store=self.epoch_store,
        )

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_01_snapshot_cow_sqlite_dedupe_and_zero_delta(self) -> None:
        with open(os.path.join(self.ws, "notes.md"), "w") as f:
            f.write("# Agent Notes\nv1\n")
        db_path = os.path.join(self.ws, "state", "memory.db")
        make_wal_sqlite(db_path, rows=500)

        # TXG 1
        r1 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:00:00Z")
        self.assertFalse(r1["skipped"])
        ub1 = r1["uberblock"]
        self.assertEqual(ub1["txg"], 1)
        self.assertEqual(ub1["epoch"], 3)
        self.assertEqual(r1["metrics"]["class_a"], 3)  # 1 pending marker + 1 pack + 1 ring (round 2 R-05)

        # Verify no plaintext leakage in R2 pack
        pack_data = self.mock_s3.objects[ub1["cas_root"]["pack_key"]]["data"]
        self.assertNotIn(b"Agent Notes", pack_data)
        self.assertNotIn(b"payload-42-", pack_data)

        # Zero-delta suppression
        self.s3.reset_metrics()
        r_same = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:05:00Z")
        self.assertTrue(r_same["skipped"])
        self.assertEqual(r_same["metrics"]["class_a"], 0)

        # Mutate 1 row in WAL-mode SQLite (leaving WAL uncheckpointed!) + edit notes.md
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE kv SET val = 'mutated-row-0' WHERE id = 0")
        conn.commit()
        # Keep connection open with WAL active during snapshot!
        try:
            self.s3.reset_metrics()
            r2 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:10:00Z")
        finally:
            conn.close()

        ub2 = r2["uberblock"]
        self.assertEqual(ub2["txg"], 2)
        self.assertEqual(r2["metrics"]["class_a"], 3)  # marker + pack + ring
        # Verify high SQLite page dedupe (>80% chunks reused)
        reused = ub2["cas_root"]["reused_chunks"]
        new_c = ub2["cas_root"]["new_chunks"]
        self.assertGreater(reused, new_c * 4, f"Expected high SQLite dedupe, got reused={reused} new={new_c}")

        # Verify no -wal/-shm sidecars stored in manifest
        m2 = self.store.fetch_manifest(ub2)
        paths = [f["path"] for f in m2["files"]]
        self.assertFalse(any(p.endswith("-wal") or p.endswith("-shm") for p in paths))

    def test_02_selectors_and_restore_to_and_promote(self) -> None:
        p = os.path.join(self.ws, "doc.txt")
        db_path = os.path.join(self.ws, "mem.db")
        make_wal_sqlite(db_path, rows=50)
        open(p, "w").write("gen-1\n")
        r1 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:00:00Z")
        ub1 = r1["uberblock"]

        open(p, "w").write("gen-2\n")
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE kv SET val='gen-2-db' WHERE id=1")
        conn.commit(); conn.close()
        r2 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:15:00Z")
        ub2 = r2["uberblock"]

        open(p, "w").write("gen-3-corrupt\n")
        r3 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:30:00Z")

        # PITR floor selector: 08:20 -> TXG 2
        show_t = self.store.show_snapshot("2026-12-31T08:20:00Z", diff_prev=True)
        self.assertEqual(show_t["uberblock"]["txg"], 2)
        self.assertIn("doc.txt", show_t["diff_prev"]["modified"])

        # Root hash prefix selector -> TXG 1
        show_h = self.store.show_snapshot("root:" + ub1["merkle_root"][:12])
        self.assertEqual(show_h["uberblock"]["txg"], 1)

        # Extract --to dir at TXG 1
        out1 = os.path.join(self.tmp, "restored-v1")
        res1 = self.store.restore("txg:1", to_dir=out1)
        self.assertTrue(res1["restored"])
        self.assertEqual(open(os.path.join(out1, "doc.txt")).read(), "gen-1\n")
        self.assertEqual(res1["sqlite_verified"][0]["integrity_check"], "ok")

        # Forward-promoting restore to TXG 2 -> becomes TXG 4 (0 new chunks!)
        res_p = self.store.restore("2026-12-31T08:20:00Z", promote=True, target_dir=self.ws, expected_epoch=3)
        self.assertEqual(res_p["new_head_txg"], 4)
        self.assertEqual(res_p["restored_from_txg"], 2)
        self.assertEqual(open(p).read(), "gen-2\n")
        c = sqlite3.connect(db_path)
        self.assertEqual(c.execute("SELECT val FROM kv WHERE id=1").fetchone()[0], "gen-2-db")
        c.close()

        # Rollback the restore itself back to TXG 3 -> becomes TXG 5!
        res_rb = self.store.restore("txg:3", promote=True, target_dir=self.ws, expected_epoch=3)
        self.assertEqual(res_rb["new_head_txg"], 5)
        self.assertEqual(open(p).read(), "gen-3-corrupt\n")

    def test_03_tamper_detection_and_corrupt_head_fallback(self) -> None:
        open(os.path.join(self.ws, "a.txt"), "w").write("hello-1\n")
        r1 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:00:00Z")
        open(os.path.join(self.ws, "a.txt"), "w").write("hello-2\n")
        r2 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:10:00Z")

        # Tamper 1 byte in TXG 2 pack -> restore must raise VerificationError
        pk2 = r2["uberblock"]["cas_root"]["pack_key"]
        orig = bytearray(self.mock_s3.objects[pk2]["data"])
        orig[25] ^= 0xFF
        self.mock_s3.objects[pk2]["data"] = bytes(orig)
        with self.assertRaises(pitr_lib.VerificationError):
            self.store.restore("txg:2", verify_only=True)

        # Corrupt head Uberblock sha256 in ring.json -> list/resolve falls back to TXG 1 with warning
        ring_k = self.store.ring_key()
        ring = pitr_lib.json.loads(self.mock_s3.objects[ring_k]["data"].decode())
        ring["entries"][-1]["sha256"] = "0" * 64
        self.mock_s3.objects[ring_k]["data"] = pitr_lib.canonical_json_bytes(ring, omit_sha256=False)
        lst = self.store.list_history(verify=True)
        self.assertEqual([e["txg"] for e in lst["entries"]], [1])
        self.assertTrue(any("Corrupt Uberblock" in w for w in lst["warnings"]))

    def test_04_epoch_fencing_and_cas_412(self) -> None:
        open(os.path.join(self.ws, "x.txt"), "w").write("v1\n")
        self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-12-31T08:00:00Z")

        # Stale epoch -> EpochFencedError
        with self.assertRaises(pitr_lib.EpochFencedError):
            self.store.snapshot(self.ws, expected_epoch=2, force=True)

        # Wrong host -> EpochFencedError
        self.epoch_store.owner = "host-b"
        with self.assertRaises(pitr_lib.EpochFencedError):
            self.store.snapshot(self.ws, expected_epoch=3, force=True)
        self.epoch_store.owner = "host-a"

        # Simulated CAS 412 race on ring.json
        with self.assertRaises(pitr_lib.RingConflictError):
            ring, _, _ = self.store.read_ring()
            self.store._put_ring_cas(ring, prev_etag='"stale-etag"')

    def test_05_gfs_prune_and_fail_closed_gc(self) -> None:
        # Gen 1 (old): TXG 1 & 2 (30 days ago)
        open(os.path.join(self.ws, "f.txt"), "w").write("old-1\n")
        r1 = self.store.snapshot(self.ws, full=True, expected_epoch=3, timestamp_override="2026-11-01T08:00:00Z")
        open(os.path.join(self.ws, "f.txt"), "w").write("old-2\n")
        r2 = self.store.snapshot(self.ws, expected_epoch=3, timestamp_override="2026-11-01T09:00:00Z")
        # Gen 2 (new): TXG 3 (today, full rollover so old packs are unreferenced!)
        open(os.path.join(self.ws, "f.txt"), "w").write("new-3\n")
        r3 = self.store.snapshot(self.ws, full=True, expected_epoch=3, timestamp_override="2026-12-31T08:00:00Z")

        # Age all packs by 2 hours
        old_dt = pitr_lib.parse_rfc3339("2026-12-31T06:00:00Z")
        for obj in self.mock_s3.objects.values():
            obj["last_modified"] = old_dt

        # First test grace window protects fresh packs
        now_dt = pitr_lib.parse_rfc3339("2026-12-31T08:30:00Z")
        pr_grace = self.store.prune(
            keep_hot="24h", keep_daily=0, keep_weekly=0, grace_secs=99999, expected_epoch=3, now_override=now_dt
        )
        self.assertEqual(pr_grace["pruned_txgs"], [1, 2])
        self.assertEqual(pr_grace["deleted_packs"], [])
        self.assertEqual(len(pr_grace["skipped_grace_packs"]), 2)

        # Now sweep with grace_secs=3600 -> old gen-1 packs deleted!
        pr_sweep = self.store.prune(
            keep_hot="24h", keep_daily=0, keep_weekly=0, grace_secs=3600, expected_epoch=3, now_override=now_dt
        )
        self.assertEqual(len(pr_sweep["deleted_packs"]), 2)
        self.assertIn(r3["uberblock"]["cas_root"]["pack_key"], self.mock_s3.objects)

        # Fail-closed GC test: corrupt retained pack -> Phase 2 aborts, 0 deletes!
        pk3 = r3["uberblock"]["cas_root"]["pack_key"]
        self.mock_s3.objects[pk3]["data"] = b"corrupted"
        with self.assertRaises(pitr_lib.GCAbortError):
            self.store.prune(keep_hot="24h", keep_daily=0, keep_weekly=0, grace_secs=0, expected_epoch=3, now_override=now_dt)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
