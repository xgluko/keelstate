#!/usr/bin/env python3
"""Fault-injection and race-safety tests for the orphan segment sweeper."""
from __future__ import annotations

import json
import struct
import unittest

import test_orphan_sweeper as base


class OrphanSweeperFaultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The base test class owns the public fixture and the test-only key
        # unwrap patch. Set it up for this independently runnable test class.
        base.OrphanSweeperTests.setUpClass()

    @classmethod
    def tearDownClass(cls):
        base.OrphanSweeperTests.tearDownClass()

    def setUp(self):
        self.fixture = base.OrphanSweeperTests.fixture
        base.OrphanSweeperTests.setUp(self)
        self.seg_key = base.OrphanSweeperTests.seg_key

    sweeper = base.OrphanSweeperTests.sweeper
    run_sweep = base.OrphanSweeperTests.run_sweep
    manifests = base.OrphanSweeperTests.manifests
    make_segment = base.OrphanSweeperTests.make_segment
    pitr = base.OrphanSweeperTests.pitr
    snapshots = base.OrphanSweeperTests.snapshots
    put_ring = base.OrphanSweeperTests.put_ring

    def restore_objects(self, objects):
        self.s3 = base.MemoryS3({})
        for key, data in objects.items():
            self.s3.put(key, data)

    def protected_segments(self, objects):
        prefix = base.DS + "segments/"
        return {key: value for key, value in objects.items()
                if key.startswith(prefix) and key != base.ORPHAN}

    def pitr_objects(self, objects):
        prefix = base.PREFIX + "pitr/"
        return {key: value for key, value in objects.items() if key.startswith(prefix)}

    def assert_protected_data(self, objects):
        current = self.s3.contents()
        for key, value in self.protected_segments(objects).items():
            self.assertEqual(current.get(key), value, f"live segment changed or disappeared: {key}")

    def assert_storage_failure(self, failure):
        self.restore_objects(failure["objects"])
        self.s3.fault = failure["fault"]
        report = self.run_sweep(apply=True)
        self.assertFalse(report["ok"], report)
        self.assertEqual(self.s3.contents(), failure["objects"])
        self.assertEqual(report["deleted"], [])
        self.assert_protected_data(failure["objects"])
        self.assertEqual(self.pitr_objects(self.s3.contents()),
                         self.pitr_objects(failure["objects"]))

    def test_storage_errors_at_each_list_and_read_stage(self):
        self.snapshots()
        initial = self.s3.contents()
        latest = self.manifests()[-1]
        parsed = base.fmt.parse_manifest(self.s3.data(latest))
        checkpoint = f"{base.DS}manifest/{parsed['checkpoints'][0]:020d}.manifest"
        sst_key = f"{base.DS}compacted/{parsed['ssts'][0]}.sst"
        ring_key = base.PREFIX + "pitr/fence/ring.json"
        ring = json.loads(self.s3.data(ring_key))
        pack_key = ring["entries"][0]["cas_root"]["pack_key"]
        owner_key = base.PREFIX + "_grail_meta/fence/owner.json"
        pitr_root = base.PREFIX + "pitr/fence/"
        baseline_key = pitr_root + "handover-baseline.json"
        segment = initial[base.ORPHAN]
        size = len(segment)
        footer_start = size - 64
        directory_start = struct.unpack_from("<Q", segment, footer_start + 12)[0]

        selectors = [
            ("dataset listing", lambda m, k, q: m == "GET" and q.get("prefix") == base.DS),
            ("PITR listing", lambda m, k, q: m == "GET" and q.get("prefix") == pitr_root),
            ("owner read", lambda m, k, q: m == "GET" and k == owner_key),
            ("ring read", lambda m, k, q: m == "GET" and k == ring_key),
            ("baseline read", lambda m, k, q: m == "GET" and k == baseline_key),
            ("latest manifest read", lambda m, k, q: m == "GET" and k == latest),
            ("checkpoint manifest read", lambda m, k, q: m == "GET" and k == checkpoint),
            ("ZeroFS key read", lambda m, k, q: m == "GET" and k == base.DS + "zerofs.key"),
            ("SST read", lambda m, k, q: m == "GET" and k == sst_key),
            ("PITR pack read", lambda m, k, q: m == "GET" and k == pack_key),
        ]
        for stage, selector in selectors:
            with self.subTest(stage=stage):
                self.assert_storage_failure({
                    "objects": initial,
                    "fault": lambda m, k, q, selector=selector:
                    (503, None, b"") if selector(m, k, q) else None,
                })

        for stage, range_start in (("segment footer read", footer_start),
                                   ("segment directory read", directory_start)):
            with self.subTest(stage=stage):
                self.restore_objects(initial)
                original = self.s3.request

                def fail_range(method, key="", body=b"", query=None,
                               extra_headers=None, _start=range_start, **kwargs):
                    headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
                    if method == "GET" and key == base.ORPHAN and headers.get("range"):
                        start = int(headers["range"].removeprefix("bytes=").split("-")[0])
                        if start == _start:
                            self.s3.calls.append((method, key, dict(query or {})))
                            return 503, None, b""
                    return original(method, key, body, query, extra_headers, **kwargs)

                self.s3.request = fail_range
                report = self.run_sweep(apply=True)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["deleted"], [])
                self.assertEqual(self.s3.contents(), initial)
                self.assert_protected_data(initial)
                self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(initial))

    def test_truncated_and_corrupt_encrypted_metadata_fail_closed(self):
        self.snapshots()
        original = self.s3.contents()
        latest = self.manifests()[-1]
        parsed = base.fmt.parse_manifest(self.s3.data(latest))
        sst_key = f"{base.DS}compacted/{parsed['ssts'][0]}.sst"
        valid_sst = original[sst_key]

        for kind, damaged in (
            ("truncated", valid_sst[:-20]),
            ("ciphertext_corruption", bytes([valid_sst[0] ^ 1]) + valid_sst[1:]),
        ):
            with self.subTest(kind=kind):
                self.restore_objects(original)
                self.s3.put(sst_key, damaged)
                before = self.s3.contents()
                report = self.run_sweep(apply=True)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["deleted"], [])
                self.assertEqual(self.s3.contents(), before)
                self.assert_protected_data(before)
                self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(before))

    def test_truncated_and_corrupt_encrypted_pitr_packs_fail_closed(self):
        self.snapshots()
        original = self.s3.contents()
        ring_key = base.PREFIX + "pitr/fence/ring.json"
        ring = json.loads(original[ring_key])
        pack_key = ring["entries"][0]["cas_root"]["pack_key"]
        pack = original[pack_key]
        offset = ring["entries"][0]["cas_root"]["manifest_offset"]
        length = ring["entries"][0]["cas_root"]["manifest_length"]
        damaged_cases = (
            ("truncated", pack[:offset + length - 1]),
            ("ciphertext_corruption", pack[:offset] + bytes([pack[offset] ^ 1]) + pack[offset + 1:]),
        )

        for kind, damaged in damaged_cases:
            with self.subTest(kind=kind):
                self.restore_objects(original)
                self.s3.put(pack_key, damaged)
                before = self.s3.contents()
                report = self.run_sweep(apply=True)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["deleted"], [])
                self.assertEqual(self.s3.contents(), before)
                self.assert_protected_data(before)
                self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(before))

    def test_concurrent_pitr_ring_change_aborts_without_deleting_live_data(self):
        self.snapshots()
        before = self.s3.contents()

        def publish_ring_change(_):
            key = base.PREFIX + "pitr/fence/ring.json"
            ring = json.loads(self.s3.data(key))
            ring["updated_at"] = "concurrent-test-update"
            self.put_ring(ring)

        report = self.run_sweep(apply=True, before_delete=publish_ring_change)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "concurrent_change")
        self.assertEqual(report["deleted"], [])
        self.assert_protected_data(before)
        self.assertEqual(set(self.pitr_objects(self.s3.contents())),
                         set(self.pitr_objects(before)))
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_delayed_orphan_arrival_mid_sweep_is_left_for_next_pass(self):
        self.snapshots()
        before = self.s3.contents()
        delayed = base.segkey(1, 91)

        def arrive(_):
            self.s3.put(delayed, self.make_segment(1, 91))

        report = self.run_sweep(apply=True, before_delete=arrive)
        self.assertTrue(report["ok"], report)
        self.assertEqual([item["key"] for item in report["deleted"]], [base.ORPHAN])
        self.assertIn(delayed, self.s3.objects)
        self.assert_protected_data(before)
        self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(before))

    def test_takeover_between_individual_deletes_stops_remaining_deletes(self):
        self.snapshots()
        second = base.segkey(1, 90)
        self.s3.put(second, self.make_segment(1, 90))
        before = self.s3.contents()
        calls = []

        def takeover_on_second(key):
            calls.append(key)
            if key == second:
                owner_key = base.PREFIX + "_grail_meta/fence/owner.json"
                owner = json.loads(self.s3.data(owner_key))
                owner["epoch"] += 1
                owner["owner"] = "takeover-test"
                self.s3.put(owner_key, json.dumps(owner).encode())

        report = self.run_sweep(apply=True, before_delete=takeover_on_second)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "concurrent_change")
        self.assertEqual(calls, [base.ORPHAN, second])
        self.assertEqual([item["key"] for item in report["deleted"]], [base.ORPHAN])
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        self.assertIn(second, self.s3.objects)
        self.assert_protected_data(before)
        self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(before))

    def test_ambiguous_delete_result_is_not_retried_and_preserves_live_and_pitr_data(self):
        self.snapshots()
        before = self.s3.contents()
        delete_calls = []

        def delete_then_fail(method, key, query):
            if method == "DELETE":
                delete_calls.append(key)
                self.s3.objects.pop(key, None)
                return 503, None, b""
            return None

        self.s3.fault = delete_then_fail
        report = self.run_sweep(apply=True)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "delete_failed")
        self.assertEqual(report["delete_outcome_unknown"], base.ORPHAN)
        self.assertEqual(delete_calls, [base.ORPHAN])
        self.assertEqual(report["deleted"], [])
        self.assert_protected_data(before)
        self.assertEqual(self.pitr_objects(self.s3.contents()), self.pitr_objects(before))


if __name__ == "__main__":
    unittest.main(verbosity=2)
