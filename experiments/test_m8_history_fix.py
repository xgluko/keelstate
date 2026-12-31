#!/usr/bin/env python3
"""Regression tests for history-fix (M8 council findings on history @ 02c6f22). Offline, in-memory S3 mock."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import datetime
import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)
import pitr_lib  # noqa: E402
from test_pitr_unit import MockS3Client, MockEpochStore  # noqa: E402


class NoOwner:
    def get_owner(self, dataset):
        return None, None


def make(es=None):
    c = MockS3Client()
    es = es if es is not None else MockEpochStore(1, "host-a")
    return c, es, pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", es)


def race_ring_once(c):
    orig = c.request
    state = {"done": False}

    def racing(method, key="", body=b"", query=None, extra_headers=None):
        h = {k.lower(): v for k, v in (extra_headers or {}).items()}
        if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
            state["done"] = True
            obj = c.objects[key]
            c.objects[key] = dict(obj, etag=c._next_etag())
        return orig(method, key, body, query, extra_headers)

    c.request = racing


class TestHistoryFix(unittest.TestCase):
    def test_h01_ring_keeps_more_than_512_entries_until_prune(self):
        c, es, st = make()
        src = _proc.mkdtemp()
        t0 = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)
        for i in range(600):
            with open(os.path.join(src, "f.txt"), "w") as f:
                f.write(f"v{i}\n")
            ts = (t0 + datetime.timedelta(minutes=2 * i)).strftime("%Y-%m-%dT%H:%M:%SZ")
            st.snapshot(src, expected_epoch=1, timestamp_override=ts)
        ring, _, _ = st.read_ring()
        txgs = sorted(int(e["txg"]) for e in ring["entries"])
        self.assertEqual(len(txgs), 600)
        self.assertEqual(txgs[0], 1)
        out = _proc.mkdtemp() + "/r"
        st.restore("txg:1", to_dir=out)
        with open(os.path.join(out, "f.txt")) as f:
            self.assertEqual(f.read(), "v0\n")

    def test_h02_failed_promote_restores_previous_target(self):
        c, es, st = make()
        src = _proc.mkdtemp()
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("OLD\n")
        st.snapshot(src, expected_epoch=1)
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("NEWER\n")
        st.snapshot(src, expected_epoch=1)
        live = _proc.mkdtemp()
        with open(os.path.join(live, "a.txt"), "w") as f:
            f.write("LIVE-UNSYNCED-WORK\n")
        race_ring_once(c)
        with self.assertRaises(pitr_lib.RingConflictError):
            st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        with open(os.path.join(live, "a.txt")) as f:
            self.assertEqual(f.read(), "LIVE-UNSYNCED-WORK\n")
        leftovers = [d for d in os.listdir(os.path.dirname(live)) if d.startswith(os.path.basename(live) + ".")]
        self.assertEqual(leftovers, [])
        # a successful promote still works and leaves no backup behind
        st.restore("txg:1", promote=True, target_dir=live, expected_epoch=1)
        with open(os.path.join(live, "a.txt")) as f:
            self.assertEqual(f.read(), "OLD\n")

    def test_h02b_promote_without_owner_record_does_not_touch_target(self):
        c, es, st_ok = make()
        src = _proc.mkdtemp()
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("snap\n")
        st_ok.snapshot(src, expected_epoch=1)
        st = pitr_lib.PitrStore(pitr_lib.MeteredS3(c), "pfx", "ds1", "master-key-for-test", "host-a", NoOwner())
        live = _proc.mkdtemp()
        with open(os.path.join(live, "a.txt"), "w") as f:
            f.write("LIVE\n")
        with self.assertRaises(pitr_lib.EpochFencedError):
            st.restore("txg:1", promote=True, target_dir=live)
        with open(os.path.join(live, "a.txt")) as f:
            self.assertEqual(f.read(), "LIVE\n")

    def test_h03_retry_after_crash_with_mtime_change_keeps_head_readable(self):
        c, es, st = make()
        src = _proc.mkdtemp()
        fp = os.path.join(src, "a.txt")
        with open(fp, "w") as f:
            f.write("v1\n")
        st.snapshot(src, expected_epoch=1)
        with open(fp, "w") as f:
            f.write("v2\n")
        orig = c.request
        armed = {"v": True}

        def crashy(method, key="", body=b"", query=None, extra_headers=None):
            if method == "PUT" and key.endswith("ring.json") and armed["v"]:
                armed["v"] = False
                raise ConnectionError("crash before ring commit")
            return orig(method, key, body, query, extra_headers)

        c.request = crashy
        with self.assertRaises(ConnectionError):
            st.snapshot(src, expected_epoch=1)
        os.utime(fp, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
        r = st.snapshot(src, expected_epoch=1)
        self.assertEqual(r["uberblock"]["txg"], 2)
        self.assertTrue(st.restore("txg:2", verify_only=True)["verified"])
        with open(fp, "w") as f:
            f.write("v3\n")
        st.snapshot(src, expected_epoch=1)

    def test_h04_missing_source_dir_is_rejected(self):
        c, es, st = make()
        src = _proc.mkdtemp()
        with open(os.path.join(src, "a.txt"), "w") as f:
            f.write("data\n")
        st.snapshot(src, expected_epoch=1)
        with self.assertRaises(pitr_lib.PitrError):
            st.snapshot(os.path.join(src, "missing"), expected_epoch=1)
        ring, _, _ = st.read_ring()
        self.assertEqual(int(ring["head_txg"]), 1)

    def test_h05_prune_fails_closed_on_corrupt_entry(self):
        import json
        c, es, st = make()
        src = _proc.mkdtemp()
        for i in range(3):
            with open(os.path.join(src, "a.txt"), "w") as f:
                f.write(f"v{i}\n")
            st.snapshot(src, expected_epoch=1, timestamp_override=f"2026-12-0{i+1}T00:00:00Z")
        rk = st.ring_key()
        ring = json.loads(c.objects[rk]["data"].decode())
        ring["entries"][0]["file_count"] = 999  # break entry sha256
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        c.objects[rk]["data"] = json.dumps(ring).encode()
        before = set(c.objects)
        with self.assertRaises(pitr_lib.GCAbortError):
            st.prune(expected_epoch=1, now_override=datetime.datetime(2026, 12, 20, tzinfo=datetime.timezone.utc))
        self.assertEqual(before, set(c.objects))


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
