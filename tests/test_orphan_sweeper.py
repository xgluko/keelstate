#!/usr/bin/env python3
"""Opt-in orphan sweeper tests using a fixture written by stock ZeroFS 2.3.7.

The fixture contains only synthetic lab data. Its public lab password is below.
"""
from __future__ import annotations

import base64
import datetime
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import orphan_format as fmt
import orphan_sweeper as osw
import pitr_lib

PASSWORD = "ks013-orphan-study-password"
MASTER = "unit-test-master-key-not-a-secret"
PREFIX = "ks013/orphan/"
DS = PREFIX + "fence/"
ORPHAN = DS + "segments/05/0000000000000001/0000000000000005"
FIXTURE = ROOT / "tests" / "fixtures" / "orphan_sweeper_zerofs_237.json"


def U(n, kind="<Q"):
    return (kind, n)


def table(fields):
    return ("table", fields)


def tables(*items):
    return ("tables", list(items))


def blob(data):
    return ("bytes", data)


def flat(fields):
    buf = bytearray(4)

    def align():
        while len(buf) % 8:
            buf.append(0)

    def write(node):
        align()
        kind, value = node
        pos = len(buf)
        if kind == "bytes":
            buf.extend(struct.pack("<I", len(value)) + value)
            return pos
        if kind == "tables":
            buf.extend(struct.pack("<I", len(value)) + bytes(4 * len(value)))
            for i, child in enumerate(value):
                target = write(child)
                p = pos + 4 + 4 * i
                struct.pack_into("<I", buf, p, target - p)
            return pos
        assert kind == "table", kind
        slots = sorted(value)
        size = 8 + 8 * len(slots)
        buf.extend(bytes(size))
        vlen = max([4] + [f + 2 for f in slots])
        vt = len(buf)
        buf.extend(bytes(vlen))
        struct.pack_into("<HH", buf, vt, vlen, size)
        struct.pack_into("<i", buf, pos, pos - vt)
        pending = []
        for i, field in enumerate(slots):
            off = 8 + 8 * i
            struct.pack_into("<H", buf, vt + field, off)
            child = value[field]
            if child[0].startswith("<"):
                struct.pack_into(child[0], buf, pos + off, child[1])
            else:
                pending.append((pos + off, child))
        for p, child in pending:
            target = write(child)
            struct.pack_into("<I", buf, p, target - p)
        return pos

    root = write(table(fields))
    struct.pack_into("<I", buf, 0, root)
    return bytes(buf)


def varint(n):
    out = bytearray()
    while n >= 128:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def compressed(data):
    n = len(data)
    out = bytearray([min(n, 15) << 4])
    if n >= 15:
        rest = n - 15
        while rest >= 255:
            out.append(255)
            rest -= 255
        out.append(rest)
    out += data
    return struct.pack("<I", n) + bytes(out)


def encrypted(key, data, aad=b""):
    return fmt.seal(key, compressed(data), os.urandom(24), aad)


def segkey(epoch, counter):
    return f"{DS}segments/{counter & 255:02x}/{epoch:016x}/{counter:016x}"


def extent(epoch, counter, inode=100):
    return (b"extent\xfe" + struct.pack(">QQ", inode, 0),
            struct.pack("<QQIQI", epoch, counter, 0, 0, 0), 0)


def counter(epoch, counter_):
    return (b"meta\x09" + struct.pack(">QQ", epoch, counter_), struct.pack("<QQ", 1, 1), 0)


class MemoryS3:
    bucket = "bkt"

    def __init__(self, data):
        self.objects = {}
        self.calls = []
        self.seq = 0
        self.page_size = 1000
        self.fault = None
        for k, v in data.items():
            self.put(PREFIX + k, v)

    def put(self, key, data, age=7200):
        self.seq += 1
        self.objects[key] = {
            "data": bytes(data),
            "etag": '"' + hashlib.md5(bytes(data)).hexdigest() + f"-{self.seq}" + '"',
            "mtime": datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=age),
        }

    def data(self, key):
        return self.objects[key]["data"]

    def contents(self):
        return {k: v["data"] for k, v in self.objects.items()}

    def request(self, method, key="", body=b"", query=None, extra_headers=None, **kwargs):
        self.calls.append((method, key, dict(query or {})))
        if self.fault:
            result = self.fault(method, key, query or {})
            if result is not None:
                return result
        headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
        query = query or {}
        if method == "GET" and query.get("list-type") == "2":
            keys = sorted(k for k in self.objects if k.startswith(query.get("prefix", "")))
            start = int(query.get("continuation-token", "0"))
            end = start + min(self.page_size, int(query.get("max-keys", "1000")))
            root = ET.Element("ListBucketResult", xmlns="http://s3.amazonaws.com/doc/2006-03-01/")
            ET.SubElement(root, "IsTruncated").text = "true" if end < len(keys) else "false"
            if end < len(keys):
                ET.SubElement(root, "NextContinuationToken").text = str(end)
            for k in keys[start:end]:
                o = self.objects[k]
                c = ET.SubElement(root, "Contents")
                for name, value in (("Key", k), ("Size", str(len(o["data"]))),
                                    ("LastModified", pitr_lib.format_rfc3339(o["mtime"])),
                                    ("ETag", o["etag"])):
                    ET.SubElement(c, name).text = value
            return 200, None, ET.tostring(root)
        if method == "GET":
            if key not in self.objects:
                return 404, None, b""
            o = self.objects[key]
            if "range" in headers:
                a, b = map(int, headers["range"].removeprefix("bytes=").split("-"))
                return 206, o["etag"], o["data"][a:b + 1]
            return 200, o["etag"], o["data"]
        if method == "PUT" and "x-amz-copy-source" in headers:
            from urllib.parse import unquote
            src = unquote(headers["x-amz-copy-source"]).split("/", 2)[2]
            if src not in self.objects:
                return 404, None, b""
            if headers.get("x-amz-copy-source-if-match", self.objects[src]["etag"]) != self.objects[src]["etag"]:
                return 412, None, b""
            if headers.get("if-none-match") == "*" and key in self.objects:
                return 412, None, b""
            self.put(key, self.objects[src]["data"], age=0)
            return 200, self.objects[key]["etag"], b"<CopyObjectResult/>"
        if method == "PUT":
            if headers.get("if-none-match") == "*" and key in self.objects:
                return 412, None, b""
            if "if-match" in headers and (key not in self.objects or self.objects[key]["etag"] != headers["if-match"]):
                return 412, None, b""
            self.put(key, body, age=0)
            return 200, self.objects[key]["etag"], b""
        if method == "DELETE":
            self.objects.pop(key, None)
            return 204, None, b""
        return 400, None, b""

    def close(self):
        pass


class OrphanSweeperTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fmt.dependencies()
        cls.fixture = {k: base64.b64decode(v) for k, v in json.loads(FIXTURE.read_text()).items()}
        original = fmt.unwrap_dek
        cls.dek = original(cls.fixture["fence/zerofs.key"], PASSWORD)
        sst = fmt.subkey(cls.dek, b"zerofs-v1-encryption")

        def unwrap(data, password):
            if data == cls.fixture["fence/zerofs.key"] and password == PASSWORD:
                return cls.dek
            return original(data, password)

        cls.patcher = mock.patch.object(fmt, "unwrap_dek", side_effect=unwrap)
        cls.patcher.start()
        cls.sst_key = sst
        cls.seg_key = fmt.subkey(cls.dek, b"zerofs-v1-segment")

    @classmethod
    def tearDownClass(cls):
        cls.patcher.stop()

    def setUp(self):
        self.s3 = MemoryS3(self.fixture)
        self.tmp = tempfile.TemporaryDirectory(prefix="ks-sweeper-")
        self.addCleanup(self.tmp.cleanup)

    def sweeper(self, **kw):
        args = dict(store=osw.Store(self.s3), prefix=PREFIX, dataset="fence",
                    password=PASSWORD, master_key=MASTER)
        args.update(kw)
        return osw.Sweeper(**args)

    def run_sweep(self, **kw):
        args = dict(enabled=True)
        args.update(kw)
        return self.sweeper().run(**args)

    def assert_aborted(self, report, before=None, reason=None):
        self.assertFalse(report["ok"], report)
        if reason:
            self.assertEqual(report["reason"], reason, report)
        if before is not None:
            self.assertEqual(self.s3.contents(), before)

    def manifests(self):
        return sorted(k for k in self.s3.objects if k.startswith(DS + "manifest/"))

    def publish_manifest(self, checkpoints=(), rows=None, wal=None):
        """Publish a synthetic new manifest; optionally add a WAL with rows."""
        latest = fmt.parse_manifest(self.s3.data(self.manifests()[-1]))
        fields = {
            8: U(1, "<B"),
            10: U(latest["writer_epoch"]),
            14: U(latest["replay_after_wal_id"]),
            16: U(latest["wal_id_last_seen"]),
            28: tables(*[table({6: U(c)}) for c in checkpoints]),
        }
        # Preserve the physical SST inventory by appending to the existing
        # manifest through a checkpoint on the previous latest manifest.
        previous = int(Path(self.manifests()[-1]).stem)
        fields[28] = tables(*[table({6: U(c)}) for c in sorted(set([previous, *checkpoints]))])
        if rows is not None:
            wid = max([latest["wal_id_last_seen"]] + [
                int(Path(k).stem) for k in self.s3.objects if k.startswith(DS + "wal/")]) + 1
            wal = wid if wal is None else wal
            self.s3.put(f"{DS}wal/{wal:020d}.sst", self.make_sst(rows))
            fields[16] = U(wal)
        key = f"{DS}manifest/{previous + 1:020d}.manifest"
        self.s3.put(key, b"\x00\x02" + flat(fields))
        return key

    def make_sst(self, rows):
        data = bytearray()
        for k, v, flags in sorted(rows):
            data += varint(0) + varint(len(k)) + varint(len(v)) + k + v + struct.pack(">QB", 10000, flags)
        data += struct.pack(">H", 0)
        block = encrypted(self.sst_key, bytes(data)) + bytes(4)
        index = flat({4: tables(table({4: U(0), 8: U(len(block), "<I")}))})
        encoded_index = encrypted(self.sst_key, index) + bytes(4)
        meta = flat({6: U(len(block)), 8: U(len(encoded_index))})
        return block + encoded_index + meta + struct.pack(">QH", len(block) + len(encoded_index), 2)

    def make_segment(self, epoch, ctr):
        directory = encrypted(self.seg_key, bytes(28), b"D" + struct.pack("<QQI", epoch, ctr, 1))
        footer = bytearray(64)
        footer[:4] = b"ZSEG"
        struct.pack_into("<II", footer, 4, 1, 1)
        struct.pack_into("<QI", footer, 12, 0, len(directory))
        struct.pack_into("<QQ", footer, 24, epoch, ctr)
        struct.pack_into("<Q", footer, 48, len(directory) + 64)
        struct.pack_into("<I", footer, 56, fmt.crc32c(directory + footer[:56]))
        return directory + bytes(footer)

    def rewrite_manifest_only(self, id_, **changes):
        """Build an isolated manifest inventory for checkpoint-specific tests."""
        source = fmt.parse_manifest(self.s3.data(f"{DS}manifest/{id_:020d}.manifest"))
        m = dict(source)
        m.update(changes)
        sst_tables = []
        for sid in m["ssts"]:
            n = 0
            for c in sid:
                n = (n << 5) | fmt.CROCKFORD.index(c)
            sst_tables.append(table({4: table({4: U(n >> 64), 6: U(n & ((1 << 64) - 1))})}))
        fields = {
            8: U(1, "<B"), 10: U(m["writer_epoch"]),
            14: U(m["replay_after_wal_id"]), 16: U(m["wal_id_last_seen"]),
            20: tables(*sst_tables),
            28: tables(*[table({6: U(c)}) for c in m["checkpoints"]]),
        }
        if m.get("extra"):
            fields.update(m["extra"])
        self.s3.put(f"{DS}manifest/{id_:020d}.manifest", struct.pack(">H", m.get("version", 2)) + flat(fields))

    def test_disabled_and_default_dry_run(self):
        before = self.s3.contents()
        r = self.sweeper().run(apply=True)
        self.assertFalse(r["enabled"])
        self.assertEqual(self.s3.calls, [])
        r = self.run_sweep()
        self.assertTrue(r["ok"], r)
        self.assertTrue(r["dry_run"])
        self.assertEqual([x["key"] for x in r["would_delete"]], [ORPHAN])
        self.assertEqual(self.s3.contents(), before)
        self.assertFalse(any(c[0] in ("PUT", "DELETE") for c in self.s3.calls))

    def test_apply_deletes_only_verified_orphan(self):
        self.s3.page_size = 3
        other = PREFIX + "other/segments/01/0000000000000001/0000000000000001"
        self.s3.put(other, b"another dataset")
        unknown = DS + "segments/ff/not-a-segment"
        self.s3.put(unknown, b"unknown")
        before = self.s3.contents()
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        before.pop(ORPHAN)
        copies = [k for k in self.s3.objects if not k.endswith((".verified", ".retained")) and k.startswith(
            PREFIX + "_grail_meta/fence/orphan-quarantine/05/0000000000000001/0000000000000005/")]
        self.assertEqual(len(copies), 1)
        quarantine = copies[0]
        self.assertEqual(self.s3.data(quarantine), self.fixture["fence/segments/05/0000000000000001/0000000000000005"])
        self.assertIn(quarantine + ".verified", self.s3.objects)
        after = self.s3.contents()
        after.pop(quarantine)
        after.pop(quarantine + ".verified")
        after.pop(quarantine + ".retained")
        self.assertEqual(after, before)
        again = self.run_sweep(apply=True)
        self.assertTrue(again["ok"], again)
        self.assertEqual(again["deleted"], [])

    def test_grace_current_epoch_and_bad_footer_are_kept(self):
        self.s3.put(ORPHAN, self.s3.data(ORPHAN), age=10)
        future = segkey(99, 1)
        current = segkey(4, 99)
        bad = segkey(1, 98)
        self.s3.put(future, self.make_segment(99, 1))
        self.s3.put(current, self.make_segment(4, 99))
        self.s3.put(bad, self.make_segment(1, 97))
        before = self.s3.contents()
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual(self.s3.contents(), before)
        self.assertEqual(r["kept"][ORPHAN], "within_grace")
        self.assertEqual(r["kept"][future], "current_or_future_epoch")
        self.assertEqual(r["kept"][current], "current_or_future_epoch")
        self.assertEqual(r["kept"][bad], "unverified_segment")
        for grace in (0, 599, -1, float("nan"), float("inf")):
            self.s3.calls.clear()
            with self.assertRaises(osw.SweepError):
                self.run_sweep(apply=True, grace=grace)
            self.assertEqual(self.s3.calls, [])

    def test_wrong_password_and_corrupt_metadata_fail_closed(self):
        before = self.s3.contents()
        r = self.sweeper(password="incorrect-lab-password").run(enabled=True, apply=True)
        self.assert_aborted(r, before, "metadata_unreadable")
        latest = self.manifests()[-1]
        m = fmt.parse_manifest(self.s3.data(latest))
        for key in (latest, f"{DS}compacted/{m['ssts'][0]}.sst",
                    f"{DS}manifest/{m['checkpoints'][0]:020d}.manifest"):
            with self.subTest(key=key):
                self.s3 = MemoryS3(self.fixture)
                self.s3.put(key, b"corrupt")
                before = self.s3.contents()
                self.assert_aborted(self.run_sweep(apply=True), before)

    def test_missing_metadata_and_unsupported_layout_abort(self):
        latest = self.manifests()[-1]
        m = fmt.parse_manifest(self.s3.data(latest))
        missing = f"{DS}compacted/{m['ssts'][0]}.sst"
        del self.s3.objects[missing]
        self.assert_aborted(self.run_sweep(apply=True), self.s3.contents())
        self.s3 = MemoryS3(self.fixture)
        self.s3.put(DS + ".zerofs_ha_leader", b"ha")
        self.assert_aborted(self.run_sweep(apply=True), self.s3.contents(), "unsupported_storage_layout")
        self.s3 = MemoryS3(self.fixture)
        self.rewrite_manifest_only(int(Path(latest).stem), extra={6: tables(table({4: blob(b"source")}))})
        self.assert_aborted(self.run_sweep(apply=True), self.s3.contents(), "metadata_unreadable")

    def test_checkpoints_and_extent_without_counter_are_protected(self):
        # Isolate an older checkpoint containing the only reference to the orphan.
        old = int(Path(self.manifests()[-1]).stem) + 1
        self.s3.put(f"{DS}manifest/{old:020d}.manifest", self.s3.data(self.manifests()[-1]))
        sid = "01MB9BJW000000000000000000"
        # Use a valid ULID (Crockford alphabet excludes no digit used here).
        self.s3.put(f"{DS}compacted/{sid}.sst", self.make_sst([extent(1, 5)]))
        self.rewrite_manifest_only(old, ssts=[sid], checkpoints=[])
        current = old + 1
        self.s3.put(f"{DS}manifest/{current:020d}.manifest", self.s3.data(f"{DS}manifest/{old:020d}.manifest"))
        self.rewrite_manifest_only(current, ssts=[], checkpoints=[old])
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertIn(ORPHAN, self.s3.objects)
        self.assertEqual(r["kept"][ORPHAN], "referenced")

    def test_unflushed_wal_and_historical_rows_are_protected(self):
        wid = max(int(Path(k).stem) for k in self.s3.objects if k.startswith(DS + "wal/")) + 1
        tomb = (counter(1, 5)[0], b"", 1)
        self.s3.put(f"{DS}wal/{wid:020d}.sst", self.make_sst([counter(1, 5)]))
        r = self.run_sweep()
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["kept"][ORPHAN], "referenced")
        self.s3.put(f"{DS}wal/{wid:020d}.sst", self.make_sst([counter(1, 5), tomb]))
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertIn(ORPHAN, self.s3.objects)

    def pitr(self):
        return pitr_lib.PitrStore(pitr_lib.MeteredS3(self.s3), PREFIX, "fence", MASTER, "test-host")

    def snapshots(self):
        source = Path(self.tmp.name) / "source"
        source.mkdir()
        p = self.pitr()
        (source / "data.txt").write_bytes(b"historical snapshot content\n")
        a = p.snapshot(str(source), full=True, force=True)
        (source / "data.txt").write_bytes(b"current content\n")
        b = p.snapshot(str(source), full=True, force=True)
        return p, a, b

    def test_pitr_retained_snapshots_survive_and_restore(self):
        p, a, b = self.snapshots()
        before = {k: v for k, v in self.s3.contents().items() if k.startswith(PREFIX + "pitr/")}
        dry = self.run_sweep()
        self.assertTrue(dry["ok"], dry)
        self.assertEqual(dry["pitr_snapshots"], 2)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual([d["key"] for d in r["deleted"]], [ORPHAN])
        self.assertEqual({k: v for k, v in self.s3.contents().items() if k.startswith(PREFIX + "pitr/")}, before)
        restored = Path(self.tmp.name) / "restored"
        p.restore("1", to_dir=str(restored))
        self.assertEqual((restored / "data.txt").read_bytes(), b"historical snapshot content\n")

    def test_migration_sidecar_is_tolerated_and_never_deleted(self):
        self.snapshots()
        side = PREFIX + "pitr/fence/migration-sidecar/cli-abc-0123.tar"
        self.s3.put(side, b"encrypted sidecar")
        before = {k: v for k, v in self.s3.contents().items() if k.startswith(PREFIX + "pitr/")}
        dry = self.run_sweep()
        self.assertTrue(dry["ok"], dry)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertNotIn(side, [d["key"] for d in r["deleted"]])
        self.assertEqual({k: v for k, v in self.s3.contents().items() if k.startswith(PREFIX + "pitr/")}, before)
        odd = PREFIX + "pitr/fence/migration-sidecar/nested/x.tar"
        self.s3.put(odd, b"?")
        self.assert_aborted(self.run_sweep(apply=True), reason="pitr_unsupported")
        self.assertIn(odd, self.s3.contents())

    def put_ring(self, ring):
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        self.s3.put(PREFIX + "pitr/fence/ring.json", json.dumps(ring).encode())

    def test_pitr_unknown_missing_or_corrupt_history_aborts(self):
        p, a, b = self.snapshots()
        saved = self.s3.contents()
        ring_key = PREFIX + "pitr/fence/ring.json"

        def unsupported():
            ring = json.loads(self.s3.data(ring_key))
            e = ring["entries"][0]
            e["checkpoint_ref"] = ORPHAN
            e["sha256"] = pitr_lib.compute_canonical_sha256(e)
            self.put_ring(ring)

        def missing_pack():
            ring = json.loads(self.s3.data(ring_key))
            del self.s3.objects[ring["entries"][0]["cas_root"]["pack_key"]]

        def pending():
            self.s3.put(PREFIX + "pitr/fence/pending/0123456789abcdef.json", b"{}")

        def handover():
            ring = json.loads(self.s3.data(ring_key))
            ring["handover_pending"] = True
            self.put_ring(ring)

        def corrupt():
            self.s3.put(ring_key, b"{}")

        def missing_ring():
            del self.s3.objects[ring_key]

        for change in (unsupported, missing_pack, pending, handover, corrupt, missing_ring):
            with self.subTest(change=change.__name__):
                self.s3 = MemoryS3({})
                for k, v in saved.items():
                    self.s3.put(k, v)
                change()
                self.assert_aborted(self.run_sweep(apply=True), self.s3.contents())
                self.assertIn(ORPHAN, self.s3.objects)

        self.s3 = MemoryS3({})
        for k, v in saved.items():
            self.s3.put(k, v)
        r = self.sweeper(master_key=None).run(enabled=True, apply=True)
        self.assert_aborted(r, saved, "missing_master_key")

    def test_concurrent_pitr_change_aborts(self):
        p, _, _ = self.snapshots()

        def change(_):
            p.restore("1", verify_only=True)
            source = Path(self.tmp.name) / "source"
            (source / "data.txt").write_bytes(b"new snapshot during sweep")
            p.snapshot(str(source), full=True, force=True)

        r = self.run_sweep(apply=True, before_delete=change)
        self.assert_aborted(r, reason="concurrent_change")
        self.assertEqual(r["deleted"], [])
        self.assertIn(ORPHAN, self.s3.objects)

    def test_concurrent_takeover_at_owner_or_manifest_aborts(self):
        def owner_change(_):
            key = PREFIX + "_grail_meta/fence/owner.json"
            owner = json.loads(self.s3.data(key))
            owner["epoch"] += 1
            owner["owner"] = "new-owner"
            self.s3.put(key, json.dumps(owner).encode())

        def manifest_change(_):
            key = self.publish_manifest(rows=[extent(1, 5)])
            m = fmt.parse_manifest(self.s3.data(key))
            self.rewrite_manifest_only(int(Path(key).stem), writer_epoch=m["writer_epoch"] + 1)

        for change in (owner_change, manifest_change):
            with self.subTest(change=change.__name__):
                self.s3 = MemoryS3(self.fixture)
                r = self.run_sweep(apply=True, before_delete=change)
                self.assert_aborted(r, reason="epoch_moved" if change is owner_change
                                     else "concurrent_change")
                self.assertEqual(r["deleted"], [])
                for k, v in self.fixture.items():
                    if k.startswith("fence/segments/"):
                        self.assertEqual(self.s3.data(PREFIX + k), v)
        retry = self.run_sweep(apply=True)
        self.assertTrue(retry["ok"], retry)
        self.assertEqual(retry["kept"][ORPHAN], "referenced")

    def test_delayed_writes_before_and_after_sweep(self):
        old = self.s3.data(ORPHAN)
        del self.s3.objects[ORPHAN]
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["deleted"], [])

        # The delayed PUT lands after sweeping. The next pass retains it while young.
        self.s3.put(ORPHAN, old, age=0)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["kept"][ORPHAN], "within_grace")

        # Rewrite the same candidate after planning: even an apparently old
        # replacement must not be deleted using the previous listing.
        self.s3.put(ORPHAN, old, age=7200)

        def rewrite(key):
            self.s3.put(key, old, age=0)

        r = self.run_sweep(apply=True, before_delete=rewrite)
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["kept"][ORPHAN], "segment_changed_or_missing")
        self.assertIn(ORPHAN, self.s3.objects)

        # A delayed WAL publication changes the metadata snapshot and aborts.
        self.s3.put(ORPHAN, old, age=7200)

        def delayed_wal(_):
            self.s3.put(DS + "wal/00000000000000000099.sst", self.make_sst([extent(1, 5)]))

        r = self.run_sweep(apply=True, before_delete=delayed_wal)
        self.assert_aborted(r, reason="concurrent_change")
        self.assertIn(ORPHAN, self.s3.objects)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["kept"][ORPHAN], "referenced")

    def test_storage_errors_and_incomplete_listing_abort(self):
        latest = self.manifests()[-1]
        faults = [
            lambda m, k, q: (503, None, b"") if m == "GET" and k == latest else None,
            lambda m, k, q: (403, None, b"") if q.get("prefix") == DS else None,
            lambda m, k, q: (200, None, b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>") if q else None,
            lambda m, k, q: (503, None, b"") if m == "GET" and k == ORPHAN else None,
        ]
        for fault in faults:
            with self.subTest():
                self.s3.fault = fault
                before = self.s3.contents()
                self.assert_aborted(self.run_sweep(apply=True), before)
        self.s3.fault = lambda m, k, q: (500, None, b"") if m == "DELETE" else None
        before = self.s3.contents()
        r = self.run_sweep(apply=True)
        # Every DELETE fails here, including removal of the redundant copy.
        left = {k: v for k, v in self.s3.contents().items() if "/orphan-quarantine/" not in k}
        self.assertEqual(left, before)
        self.assertFalse(r["ok"], r)
        self.assertEqual(r["reason"], "delete_failed")
        self.assertEqual(r["delete_outcome_unknown"], ORPHAN)
        self.assertEqual([c[1] for c in self.s3.calls if c[0] == "DELETE"], [ORPHAN])

    def test_delete_limit(self):
        extra = segkey(1, 90)
        self.s3.put(extra, self.make_segment(1, 90))
        r = self.run_sweep(apply=True, max_delete=1)
        self.assertTrue(r["ok"], r)
        self.assertEqual(len(r["deleted"]), 1)
        self.assertEqual(sum(k in self.s3.objects for k in (ORPHAN, extra)), 1)

    def test_cli_disabled_adds_no_wire_requests(self):
        backing = self.s3
        wire = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_one(self):
                u = urlsplit(self.path)
                wire.append((self.command, u.path))
                q = {k: v[0] for k, v in parse_qs(u.query).items()}
                path = unquote(u.path)
                key = path[len("/bkt/"):] if path.startswith("/bkt/") else ""
                size = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(size) if size else b""
                st, etag, data = backing.request(self.command, key, body, q, dict(self.headers))
                self.send_response(st)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                if etag:
                    self.send_header("ETag", etag)
                self.end_headers()
                self.wfile.write(data)

            do_GET = handle_one
            do_PUT = handle_one
            do_DELETE = handle_one
            do_HEAD = handle_one

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            tmp = Path(self.tmp.name)
            cfg = tmp / "config.json"
            cfg.write_text(json.dumps({
                "schema_version": 1, "host_id": "test", "registry_dir": str(tmp / "reg"),
                "r2": {"endpoint": f"http://127.0.0.1:{server.server_port}", "bucket": "bkt",
                       "prefix": PREFIX, "region": "us-east-1", "allow_http": True},
                "datasets": {"fence": {"id": "fence"}},
            }))
            env = {"PATH": os.environ.get("PATH", ""), "HOME": str(tmp), "GRAIL_R2_CONFIG": "none",
                   "AWS_ACCESS_KEY_ID": "lab-access", "AWS_SECRET_ACCESS_KEY": "lab-secret",
                   "GRAIL_BUNDLE": f"lab-access:lab-secret:{MASTER}", "ZEROFS_PASSWORD": PASSWORD,
                   "PYTHONDONTWRITEBYTECODE": "1"}

            def cli(*args):
                p = subprocess.run([sys.executable, "-S", str(ROOT / "bin" / "keelstate"), "sweep-orphans",
                                    "--config", str(cfg), "--dataset", "fence", *args],
                                   env=env, capture_output=True, text=True, timeout=30)
                return p.returncode, json.loads(p.stdout)

            rc, r = cli()
            self.assertEqual(rc, 0, r)
            self.assertFalse(r["enabled"])
            rc, r = cli("--apply")
            self.assertEqual(rc, 2, r)
            self.assertEqual(wire, [])

            # Exercise grailctl dispatch and actual S3Client ledger accounting.
            env["GRAIL_R2_CLASS_A_HARD_LIMIT"] = "1"
            rc, r = cli("--enable-orphan-sweep", "--apply")
            self.assertEqual((rc, r["reason"]), (7, "r2_class_a_hard_limit"))
            self.assertEqual(r["class_a_requests"], 1)
            self.assertEqual(len(wire), 1)
            del env["GRAIL_R2_CLASS_A_HARD_LIMIT"]
            env["GRAIL_R2_PER_VOLUME_HARD_LIMIT"] = "1"
            rc, r = cli("--enable-orphan-sweep")
            self.assertEqual((rc, r["reason"]), (7, "r2_class_a_hard_limit"))
            self.assertEqual(len(wire), 1)
            del env["GRAIL_R2_PER_VOLUME_HARD_LIMIT"]
            rc, r = cli("--enable-orphan-sweep", "--max-class-a", "1")
            self.assertEqual((rc, r["reason"]), (7, "class_a_budget_exhausted"))
            self.assertEqual(len(wire), 2)

            rc, r = cli("--enable-orphan-sweep")
            self.assertEqual(rc, 0, r)
            self.assertTrue(r["dry_run"])
            self.assertEqual([x["key"] for x in r["would_delete"]], [ORPHAN])
            self.assertTrue(wire)
            self.assertFalse(any(m == "DELETE" for m, _ in wire))
            rc, r = cli("--enable-orphan-sweep", "--apply")
            self.assertEqual(rc, 0, r)
            self.assertEqual([x["key"] for x in r["deleted"]], [ORPHAN])
            self.assertNotIn(ORPHAN, backing.objects)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
