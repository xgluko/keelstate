#!/usr/bin/env python3
"""Fault tests for changes between the last pre-delete check and DELETE."""
from __future__ import annotations

import json
import unittest

import test_orphan_sweeper as base

QPREFIX = base.PREFIX + "_grail_meta/fence/orphan-quarantine/05/0000000000000001/0000000000000005/"


def qcopies(s3):
    return sorted(k for k in s3.objects if k.startswith(QPREFIX) and not k.endswith(".verified"))


class OrphanSweeperAtomicityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base.OrphanSweeperTests.setUpClass()

    @classmethod
    def tearDownClass(cls):
        base.OrphanSweeperTests.tearDownClass()

    def setUp(self):
        self.fixture = base.OrphanSweeperTests.fixture
        base.OrphanSweeperTests.setUp(self)
        self.seg_key = base.OrphanSweeperTests.seg_key
        self.sst_key = base.OrphanSweeperTests.sst_key

    sweeper = base.OrphanSweeperTests.sweeper
    run_sweep = base.OrphanSweeperTests.run_sweep
    make_segment = base.OrphanSweeperTests.make_segment
    make_sst = base.OrphanSweeperTests.make_sst
    publish_manifest = base.OrphanSweeperTests.publish_manifest

    def quar(self):
        copies = qcopies(self.s3)
        return copies[0] if copies else QPREFIX

    def race_at_delete(self, change, key=base.ORPHAN):
        """Run the change right before the DELETE of key is applied."""
        state = {"fired": False}
        inner = self.s3.fault

        def fault(method, k, query):
            if method == "DELETE" and k == key and not state["fired"]:
                state["fired"] = True
                change()
            return inner(method, k, query) if inner else None

        self.s3.fault = fault
        return state

    def bump_owner(self):
        key = base.PREFIX + "_grail_meta/fence/owner.json"
        owner = json.loads(self.s3.data(key))
        owner["epoch"] += 1
        self.s3.put(key, json.dumps(owner).encode())

    def test_unchanged_delete_keeps_verified_quarantine_copy(self):
        old = self.s3.data(base.ORPHAN)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual([x["key"] for x in r["deleted"]], [base.ORPHAN])
        self.assertEqual(r["quarantined"], [self.quar()])
        self.assertEqual(r["restored"], [])
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        self.assertEqual(self.s3.data(self.quar()), old)

    def test_owner_change_between_last_check_and_delete_is_restored(self):
        old = self.s3.data(base.ORPHAN)
        state = self.race_at_delete(self.bump_owner)
        r = self.run_sweep(apply=True)
        self.assertTrue(state["fired"])
        self.assertFalse(r["ok"], r)
        self.assertIn(r["reason"], ("concurrent_change", "epoch_moved"))
        self.assertEqual(r["exit_code"], 4)
        self.assertEqual(r["deleted"], [])
        self.assertEqual([x["key"] for x in r["restored"]], [base.ORPHAN])
        self.assertEqual(self.s3.data(base.ORPHAN), old)

    def test_reference_published_between_last_check_and_delete_is_restored(self):
        old = self.s3.data(base.ORPHAN)

        def publish():
            self.s3.put(base.DS + "wal/00000000000000000099.sst",
                        self.make_sst([base.extent(1, 5)]))

        state = self.race_at_delete(publish)
        r = self.run_sweep(apply=True)
        self.assertTrue(state["fired"])
        self.assertFalse(r["ok"], r)
        self.assertEqual(r["deleted"], [])
        self.assertEqual(self.s3.data(base.ORPHAN), old)
        self.s3.fault = None
        again = self.run_sweep(apply=True)
        self.assertTrue(again["ok"], again)
        self.assertEqual(again["kept"][base.ORPHAN], "referenced")

    def test_ring_change_between_last_check_and_delete_is_restored(self):
        old = self.s3.data(base.ORPHAN)

        def ring():
            key = base.PREFIX + "pitr/fence/ring.json"
            self.s3.put(key, self.s3.data(key) + b" ")

        state = self.race_at_delete(ring)
        r = self.run_sweep(apply=True)
        self.assertTrue(state["fired"])
        self.assertFalse(r["ok"], r)
        self.assertEqual(r["deleted"], [])
        self.assertEqual(self.s3.data(base.ORPHAN), old)

    def test_ambiguous_delete_that_removed_object_during_takeover_is_restored(self):
        old = self.s3.data(base.ORPHAN)

        def change():
            self.bump_owner()
            del self.s3.objects[base.ORPHAN]

        state = self.race_at_delete(change)
        original = self.s3.fault

        def fault(method, k, query):
            res = original(method, k, query)
            if method == "DELETE" and k == base.ORPHAN:
                return 500, None, b""
            return res

        self.s3.fault = fault
        r = self.run_sweep(apply=True)
        self.assertTrue(state["fired"])
        self.assertFalse(r["ok"], r)
        self.assertEqual(self.s3.data(base.ORPHAN), old)

    def test_later_reference_to_deleted_segment_is_restored_from_quarantine(self):
        old = self.s3.data(base.ORPHAN)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        # A delayed WAL lands after the sweep and references the deleted segment.
        self.s3.put(base.DS + "wal/00000000000000000099.sst",
                    self.make_sst([base.extent(1, 5)]))
        dry = self.run_sweep()
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        self.assertEqual(dry["restored"], [])
        again = self.run_sweep(apply=True)
        self.assertEqual([x["key"] for x in again["restored"]], [base.ORPHAN])
        self.assertEqual(self.s3.data(base.ORPHAN), old)
        self.assertEqual(again["kept"].get(base.ORPHAN), "referenced")

    def test_quarantine_expires_after_grace_when_still_unreferenced(self):
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertIn(self.quar(), self.s3.objects)
        again = self.run_sweep(apply=True)
        self.assertTrue(again["ok"], again)
        self.assertIn(self.quar(), self.s3.objects)
        qkey = self.quar()
        self.s3.objects[qkey]["mtime"] -= base.datetime.timedelta(seconds=7200)
        later = self.run_sweep(apply=True)
        self.assertTrue(later["ok"], later)
        self.assertEqual(later["quarantine_expired"], [qkey])
        self.assertEqual(qcopies(self.s3), [])

    def test_failed_copy_prevents_delete(self):
        before = self.s3.contents()
        self.s3.fault = lambda m, k, q: (500, None, b"") if m == "PUT" else None
        r = self.run_sweep(apply=True)
        self.assertFalse(r["ok"], r)
        self.assertEqual(r["deleted"], [])
        self.assertEqual(self.s3.contents(), before)
        self.assertFalse(any(m == "DELETE" for m, _, _ in self.s3.calls))

    def test_dry_run_does_not_touch_quarantine(self):
        before = self.s3.contents()
        r = self.run_sweep()
        self.assertTrue(r["ok"], r)
        self.assertEqual(self.s3.contents(), before)
        self.assertFalse(any(c[0] in ("PUT", "DELETE") for c in self.s3.calls))

    def test_ambiguous_delete_keeps_quarantine_copy(self):
        self.s3.fault = lambda m, k, q: (500, None, b"") if m == "DELETE" else None
        r = self.run_sweep(apply=True)
        self.assertFalse(r["ok"], r)
        self.assertIn(base.ORPHAN, self.s3.objects)
        self.assertEqual(r["quarantined"], [self.quar()])
        self.assertIn(self.quar(), self.s3.objects)

    def test_expiry_keeps_copy_when_existing_segment_differs(self):
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        old = self.s3.data(self.quar())
        self.s3.put(base.ORPHAN, bytes([old[0] ^ 1]) + old[1:], age=7200)
        self.s3.objects[self.quar()]["mtime"] -= base.datetime.timedelta(seconds=7200)
        later = self.run_sweep(apply=True)
        self.assertIn(self.quar(), self.s3.objects)
        self.assertNotIn(self.quar(), later["quarantine_expired"])

    def test_expiry_of_old_copy_keeps_copy_of_new_deletion(self):
        # An old copy of a segment that exists again is expired, but a copy made
        # by a new deletion of the same segment is a separate object.
        old_copy = QPREFIX + "0000000000000001"
        self.s3.put(old_copy, self.s3.data(base.ORPHAN), age=7200)
        self.s3.put(old_copy + ".verified", b"", age=7200)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        copies = qcopies(self.s3)
        self.assertEqual(len(copies), 1, copies)
        self.assertNotIn(old_copy, copies)
        self.assertEqual(r["quarantine_expired"], [old_copy])
        self.assertEqual(r["quarantined"], copies)
        self.assertEqual(self.s3.data(copies[0]), self.fixture["fence/segments/05/0000000000000001/0000000000000005"])

    def test_recovery_refuses_conflicting_copies(self):
        old = self.s3.data(base.ORPHAN)
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.s3.put(QPREFIX + "0000000000000002", bytes([old[0] ^ 1]) + old[1:], age=0)
        self.s3.put(QPREFIX + "0000000000000002.verified", b"", age=0)
        self.s3.put(base.DS + "wal/00000000000000000099.sst",
                    self.make_sst([base.extent(1, 5)]))
        again = self.run_sweep(apply=True)
        self.assertFalse(again["ok"], again)
        self.assertEqual(again["restored"], [])
        self.assertNotIn(base.ORPHAN, self.s3.objects)

    def test_failed_copy_verification_leaves_no_copy(self):
        original = self.s3.request

        def request(method, key="", body=b"", query=None, extra_headers=None, **kw):
            res = original(method, key, body, query, extra_headers, **kw)
            if method == "PUT" and "x-amz-copy-source" in {k.lower() for k in (extra_headers or {})}:
                self.s3.objects[key]["data"] = b"corrupt"
            return res

        self.s3.request = request
        r = self.run_sweep(apply=True)
        self.assertFalse(r["ok"], r)
        self.assertIn(base.ORPHAN, self.s3.objects)
        self.assertEqual(qcopies(self.s3), [])


if __name__ == "__main__":
    unittest.main()
