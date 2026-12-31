import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

#!/usr/bin/env python3
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_sqlite_lane_review import ReviewTests, PW
import sqlite_lane as sl
import sqlite_lane_gc as gc


class GCReviewTests(ReviewTests):
    def prepare(self):
        for i in range(4):
            if i:
                self.add(i + 1, reset=True)
            self.shipper().sync_once()

    def run_gc(self, **kw):
        args = dict(keep_previous=0, password=PW)
        args.update(kw)
        return gc.gc_sqlite_lane(self.store, "ds", "db", "host-a", 1, **args)

    def latest_wal(self):
        return [k for k in self.wal_keys() if "/gen-000004/" in k][0]

    def test_gc_corrupt_head_wal_preserves_fallbacks(self):
        self.prepare()
        k = self.latest_wal()
        original = self.store.client.objects[k]
        meta, hdr, frames = self.decode(k)
        bad = bytearray(frames)
        bad[-1] ^= 1
        self.encode(k, meta, hdr, bytes(bad))
        for replacement in (self.store.client.objects[k], sl._pack_blob(b"broken", self.key, k)):
            self.store.client.objects[k] = replacement
            before = dict(self.store.client.objects)
            with self.assertRaises(sl.SqliteLaneError) as cm:
                self.run_gc()
            self.assertEqual(cm.exception.reason, "gc_unsafe_head")
            self.assertEqual(self.store.client.objects, before)
        self.store.client.objects[k] = original
        result = self.run_gc()
        self.assertEqual(result["kept_generations"], ["epoch-1/gen-000004"])
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_gc_malformed_owner_deletes_nothing(self):
        self.prepare()
        before = dict(self.store.client.objects)
        for owner in ({"owner": "host-a"}, {"owner": "host-a", "epoch": None},
                      {"owner": "host-a", "epoch": True}, {"owner": "host-a", "epoch": "1"}):
            self.store.owner = owner
            with self.assertRaises(sl.SqliteLaneError) as cm:
                self.run_gc()
            self.assertEqual(cm.exception.reason, "invalid_owner_record")
            self.assertEqual(self.store.client.objects, before)

    def test_gc_overlapping_retry_segments(self):
        self.prepare()
        with open(self.state, "rb") as f:
            previous = f.read()
        self.add(10)
        self.shipper().sync_once()
        with open(self.state, "wb") as f:
            f.write(previous)
        self.add(11)
        self.shipper().sync_once()
        result = self.run_gc(dry_run=True)
        # A retry after lost state now starts a fresh base generation instead of
        # uploading an overlapping WAL segment, so generation 4 is superseded by 5.
        self.assertEqual(result["candidate_generations"],
                         ["epoch-1/gen-000001", "epoch-1/gen-000002", "epoch-1/gen-000003", "epoch-1/gen-000004"])
        self.assertEqual(result["kept_generations"], ["epoch-1/gen-000005"])
        self.run_gc()
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())


def load_tests(loader, tests, pattern):
    suite = unittest.TestSuite()
    for name in sorted(GCReviewTests.__dict__):
        if name.startswith("test_"):
            suite.addTest(GCReviewTests(name))
    return suite


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
