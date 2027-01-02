#!/usr/bin/env python3
"""Regression tests for orphan sweeper safety hardening."""
from __future__ import annotations

import builtins
import io
import itertools
import json
import unittest
import urllib.request
from email.message import Message
from unittest import mock

import test_orphan_sweeper as base


class OrphanSweeperHardeningTests(unittest.TestCase):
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
    snapshots = base.OrphanSweeperTests.snapshots
    manifests = base.OrphanSweeperTests.manifests
    put_ring = base.OrphanSweeperTests.put_ring
    make_segment = base.OrphanSweeperTests.make_segment
    make_sst = base.OrphanSweeperTests.make_sst
    publish_manifest = base.OrphanSweeperTests.publish_manifest
    pitr = base.OrphanSweeperTests.pitr
    segkey = staticmethod(base.segkey)

    @staticmethod
    def owner_key():
        return base.PREFIX + "_grail_meta/fence/owner.json"

    @staticmethod
    def ring_key():
        return base.PREFIX + "pitr/fence/ring.json"

    def with_budget(self, budget, max_class_a=None):
        return base.osw.Sweeper(
            base.osw.Store(self.s3, budget=budget, max_class_a=max_class_a),
            base.PREFIX, "fence", base.PASSWORD, master_key=base.MASTER,
        )

    def test_ring_epoch_ahead_aborts_dry_run_and_apply(self):
        self.snapshots()
        original = self.s3.contents()
        for apply in (False, True):
            with self.subTest(apply=apply):
                self.s3 = base.MemoryS3({})
                for key, value in original.items():
                    self.s3.put(key, value)
                ring = json.loads(self.s3.data(self.ring_key()))
                owner = json.loads(self.s3.data(self.owner_key()))
                ring["owner_epoch"] = owner["epoch"] + 1
                self.put_ring(ring)
                before = self.s3.contents()
                report = self.run_sweep(apply=apply)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["reason"], "epoch_mismatch")
                self.assertEqual(report["exit_code"], 8)
                self.assertEqual(report["deleted"], [])
                self.assertEqual(self.s3.contents(), before)

    def test_ring_behind_owner_is_accepted(self):
        self.snapshots()
        ring = json.loads(self.s3.data(self.ring_key()))
        owner = json.loads(self.s3.data(self.owner_key()))
        self.assertLess(max(ring[k] for k in ("owner_epoch", "writer_epoch", "head_epoch")),
                        owner["epoch"])
        report = self.run_sweep(apply=True)
        self.assertTrue(report["ok"], report)
        self.assertEqual([d["key"] for d in report["deleted"]], [base.ORPHAN])

    def test_invalid_ring_epochs_abort_before_delete(self):
        self.snapshots()
        self.s3.calls.clear()
        original = json.loads(self.s3.data(self.ring_key()))
        fields = ("owner_epoch", "writer_epoch", "head_epoch")
        cases = [dict(original, **{k: v}) for k in fields for v in (-1, True, False, "1", 1.0, None)]
        cases.append({k: v for k, v in original.items() if k not in fields})
        for ring in cases:
            with self.subTest(epochs=[ring.get(k) for k in fields]):
                self.put_ring(ring)
                report = self.run_sweep(apply=True)
                self.assertEqual(report["reason"], "pitr_corrupt", report)
                self.assertEqual(report["deleted"], [])
        self.assertFalse(any(m == "DELETE" for m, _, _ in self.s3.calls))

    def test_publication_during_final_snapshot_ring_get(self):
        self.snapshots()
        saved = self.s3.contents()
        for change, reason in (("wal", "concurrent_change"), ("owner", "epoch_moved"),
                               ("ring", "concurrent_change")):
            with self.subTest(change=change):
                self.s3 = base.MemoryS3({})
                for key, data in saved.items():
                    self.s3.put(key, data)
                ring_reads = 0

                def fault(method, key, query):
                    nonlocal ring_reads
                    if method != "GET" or key != self.ring_key():
                        return
                    ring_reads += 1
                    if ring_reads != 4:  # initial, preflight, reference reread, final snapshot
                        return
                    old = self.s3.objects[key]
                    if change == "wal":
                        self.publish_manifest(rows=[base.extent(1, 5)])
                    elif change == "owner":
                        owner = json.loads(self.s3.data(self.owner_key()))
                        owner["epoch"] += 1
                        self.s3.put(self.owner_key(), json.dumps(owner).encode())
                    else:
                        self.s3.put(key, old["data"])  # ETag alone changes
                    return 200, old["etag"], old["data"]

                self.s3.fault = fault
                report = self.run_sweep(apply=True)
                self.assertEqual(report["reason"], reason, report)
                self.assertEqual(report["deleted"], [])
                self.assertFalse(any(m == "DELETE" for m, _, _ in self.s3.calls))
                self.assertIn(base.ORPHAN, self.s3.objects)

    def _inject_on_last_predelete_read(self, target, change):
        """Apply a change while the last owner/ring/list read before DELETE runs."""
        state = {"armed": False, "done": False}
        ring_key = self.ring_key()
        owner_key = self.owner_key()

        def fault(method, key, query):
            if method == "DELETE":
                return None
            is_list = method == "GET" and (query or {}).get("list-type") == "2"                 and (query or {}).get("prefix") == base.DS
            hit = (target == "list" and is_list) or (target == "ring" and key == ring_key)                 or (target == "owner" and key == owner_key)
            if not hit:
                return None
            # Armed by before_delete, so the change lands on the first matching
            # read of the pre-delete rechecks.
            if not state["armed"]:
                return None
            if state["done"]:
                return None
            state["done"] = True
            if change == "wal":
                self.publish_manifest(rows=[base.extent(1, 5)])
            elif change == "owner":
                owner = json.loads(self.s3.data(owner_key))
                owner["epoch"] += 1
                self.s3.put(owner_key, json.dumps(owner).encode())
            return None

        def arm(_):
            state["armed"] = True

        self.s3.fault = fault
        return arm, state

    def test_change_during_last_reads_before_delete_aborts(self):
        self.snapshots()
        saved = self.s3.contents()
        for target, change in (("ring", "wal"), ("list", "owner"), ("owner", "wal")):
            with self.subTest(target=target, change=change):
                self.s3 = base.MemoryS3({})
                for key, data in saved.items():
                    self.s3.put(key, data)
                arm, state = self._inject_on_last_predelete_read(target, change)
                report = self.run_sweep(apply=True, before_delete=arm)
                self.assertTrue(state["done"], "injection did not fire")
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["deleted"], [])
                self.assertFalse(any(m == "DELETE" for m, _, _ in self.s3.calls))
                self.assertIn(base.ORPHAN, self.s3.objects)

    def test_owner_or_ring_epoch_move_aborts_before_deletion(self):
        self.snapshots()
        original = self.s3.contents()
        for target, apply in itertools.product(("owner", "ring"), (False, True)):
            with self.subTest(target=target, apply=apply):
                self.s3 = base.MemoryS3({})
                for key, value in original.items():
                    self.s3.put(key, value)
                def move(_):
                    if target == "owner":
                        key = self.owner_key()
                        owner = json.loads(self.s3.data(key))
                        owner["epoch"] += 1
                        self.s3.put(key, json.dumps(owner).encode())
                    else:
                        ring = json.loads(self.s3.data(self.ring_key()))
                        ring["writer_epoch"] += 1
                        self.put_ring(ring)

                report = self.run_sweep(apply=apply, before_delete=move)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["reason"], "epoch_moved")
                self.assertEqual(report["exit_code"], 4)
                self.assertEqual(report["deleted"], [])
                self.assertIn(base.ORPHAN, self.s3.objects)

    def test_class_a_ledger_limit_stops_before_following_delete(self):
        second = self.segkey(1, 90)
        self.s3.put(second, self.make_segment(1, 90))

        class ExhaustAfterFirstDelete:
            def check(inner_self):
                if any(method == "DELETE" for method, _, _ in self.s3.calls):
                    raise base.osw.SweepError("monthly hard limit reached",
                                              "r2_class_a_hard_limit", 7)

        report = self.with_budget(ExhaustAfterFirstDelete()).run(enabled=True, apply=True)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "r2_class_a_hard_limit")
        self.assertEqual(report["exit_code"], 7)
        self.assertEqual([x["key"] for x in report["deleted"]], [base.ORPHAN])
        self.assertIn(second, self.s3.objects)
        self.assertEqual([key for method, key, _ in self.s3.calls if method == "DELETE"],
                         [base.ORPHAN])

    def test_budget_refusal_at_delete_has_no_unknown_outcome(self):
        baseline = self.run_sweep(apply=True)
        self.assertTrue(baseline["ok"], baseline)
        delete_index = next(i for i, call in enumerate(self.s3.calls) if call[0] == "DELETE")
        self.s3 = base.MemoryS3(self.fixture)
        budget = mock.Mock()
        budget.check.side_effect = [None] * delete_index + [OSError("private-ledger-secret")]
        report = self.with_budget(budget).run(enabled=True, apply=True)
        self.assertEqual(report["exit_code"], 7)
        self.assertEqual(report["deleted"], [])
        self.assertNotIn("delete_outcome_unknown", report)
        self.assertNotIn("private-ledger-secret", json.dumps(report))
        self.assertEqual(len(self.s3.calls), delete_index)
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_ledger_write_failure_prevents_request_and_retry(self):
        client = base.osw.s3_epoch.S3Client(
            "https://example.invalid", "bucket", "access", "secret",
            usage_registry_dir=self.tmp.name, usage_dataset="fence")
        sweeper = self.sweeper(store=base.osw.Store(client, budget=mock.Mock()))
        with mock.patch.object(client, "_request_once") as wire, \
                mock.patch.object(base.osw.r2_usage, "record_ops",
                                  side_effect=OSError("private-ledger-secret")):
            report = sweeper.run(enabled=True, apply=True)
            wire.assert_not_called()
            self.assertEqual(report["exit_code"], 7)
            self.assertNotIn("private-ledger-secret", json.dumps(report))
        with mock.patch.object(client, "_request_once", return_value=(503, None, b"secret")) as wire:
            report = sweeper.run(enabled=True)
            wire.assert_called_once()
            self.assertEqual(report["class_a_requests"], 1)
            usage = base.osw.r2_usage.get_month_usage(self.tmp.name)
            self.assertEqual(usage["total"]["class_a"], 1)
            self.assertNotIn("secret", json.dumps(report))

    def test_nested_and_unusual_compacted_objects_are_protected(self):
        for suffix in ("nested/table.sst", "odd name.SST", "unrecognized"):
            with self.subTest(suffix=suffix):
                key = base.DS + "compacted/" + suffix
                self.s3.put(key, b"old")
                report = self.run_sweep(apply=True, before_delete=lambda _: self.s3.put(key, b"new"))
                self.assertEqual(report["reason"], "concurrent_change")
                self.assertEqual(report["deleted"], [])
                self.assertEqual(self.s3.data(key), b"new")
                self.assertIn(base.ORPHAN, self.s3.objects)

    def test_cap_during_final_check_reports_completed_delete_and_resets(self):
        sweeper = self.sweeper()
        report = sweeper.run(enabled=True, apply=True, max_class_a=19)
        self.assertEqual(report["reason"], "class_a_budget_exhausted")
        self.assertEqual([item["key"] for item in report["deleted"]], [base.ORPHAN])
        self.assertNotIn("delete_outcome_unknown", report)
        self.assertNotIn(base.ORPHAN, self.s3.objects)
        second = sweeper.run(enabled=True, max_class_a=1)
        self.assertEqual(second["class_a_requests"], 1)

    def test_epoch_moves_during_reference_reread(self):
        sweeper = self.sweeper()
        read = sweeper.references

        def move_after_read(snapshot):
            result = read(snapshot)
            if reread.call_count == 2:
                owner = json.loads(self.s3.data(self.owner_key()))
                owner["epoch"] += 1
                self.s3.put(self.owner_key(), json.dumps(owner).encode())
            return result

        with mock.patch.object(sweeper, "references", side_effect=move_after_read) as reread:
            report = sweeper.run(enabled=True, apply=True)
        self.assertEqual(report["reason"], "epoch_moved")
        self.assertEqual(report["deleted"], [])
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_pagination_stops_at_invocation_cap(self):
        self.s3.page_size = 1
        report = self.run_sweep(apply=True, max_class_a=2)
        self.assertEqual(report["reason"], "class_a_budget_exhausted")
        self.assertEqual(report["class_a_requests"], 2)
        self.assertEqual([q.get("continuation-token") for _, _, q in self.s3.calls], [None, "1"])
        self.assertEqual(report["deleted"], [])

    def test_monthly_reservation_rechecks_after_competing_client(self):
        usage = base.osw.r2_usage
        for host, volume, competitor in ((1, 0, "other"), (10, 1, "fence")):
            with self.subTest(host=host, volume=volume):
                registry = self.tmp.name + "/" + competitor
                budget = base.osw.ClassABudget(usage, registry, "fence", {
                    "class_a_warn": 0, "class_a_hard_limit": host,
                    "per_volume_class_a_hard_limit": volume})
                client = base.osw.s3_epoch.S3Client(
                    "https://example.invalid", "bucket", "access", "secret",
                    usage_registry_dir=registry, usage_dataset="fence")
                check = budget.check

                def compete():
                    check()
                    usage.record_ops(registry, competitor, {"class_a": 1})

                with mock.patch.object(budget, "check", side_effect=compete), \
                        mock.patch.object(client, "_request_once") as wire:
                    report = self.sweeper(store=base.osw.Store(client, budget)).run(enabled=True)
                wire.assert_not_called()
                self.assertEqual(report["reason"], "r2_class_a_hard_limit", report)
                self.assertEqual(report["class_a_requests"], 0)
                self.assertEqual(usage.get_month_usage(registry)["total"]["class_a"], 1)

    def test_reservation_counts_open_batch_without_sealing_it(self):
        usage = base.osw.r2_usage
        registry = self.tmp.name
        with usage.batch_ledger(registry):
            usage.record_ops(registry, "fence", {"class_a": 1})
            with self.assertRaises(usage.ClassALimitReached):
                usage.record_ops(registry, "fence", {"class_a": 1}, class_a_limits=(1, 0))
            usage.record_ops(registry, "fence", {"class_a": 1}, class_a_limits=(2, 0))
            usage.record_ops(registry, "fence", {"class_a": 1})
        self.assertEqual(usage.get_month_usage(registry)["total"]["class_a"], 3)

    def test_monthly_cap_stops_mid_pagination(self):
        usage = base.osw.r2_usage
        budget = base.osw.ClassABudget(usage, self.tmp.name, "fence", {
            "class_a_warn": 0, "class_a_hard_limit": 2})
        client = base.osw.s3_epoch.S3Client(
            "https://example.invalid", "bucket", "access", "secret",
            usage_registry_dir=self.tmp.name, usage_dataset="fence")
        self.s3.page_size = 1

        def page(endpoint, target, *args):
            query = dict(base.parse_qs(base.urlsplit(target).query))
            return self.s3.request("GET", query={k: v[0] for k, v in query.items()})

        with mock.patch.object(client, "_request_once", side_effect=page) as wire:
            report = self.sweeper(store=base.osw.Store(client, budget)).run(enabled=True, apply=True)
        self.assertEqual(report["reason"], "r2_class_a_hard_limit", report)
        self.assertEqual(report["class_a_requests"], 2)
        self.assertEqual(wire.call_count, 2)
        self.assertEqual(self.s3.calls[-1][2]["continuation-token"], "1")
        self.assertEqual(usage.get_month_usage(self.tmp.name)["total"]["class_a"], 2)

    def test_urlopen_redirect_does_not_send_another_list(self):
        s3 = base.osw.s3_epoch
        client = s3.S3Client("http://127.0.0.1", "bucket", "access", "secret")
        response = io.BytesIO()
        response.code = response.status = 302
        response.msg = "Found"
        response.headers = Message()
        response.info = lambda: response.headers
        response.headers["Location"] = "http://127.0.0.1/another"
        with mock.patch.object(s3, "_use_urlopen", return_value=True), \
                mock.patch.object(urllib.request.HTTPHandler, "http_open", return_value=response) as send:
            report = self.sweeper(store=base.osw.Store(client)).run(enabled=True)
        send.assert_called_once()
        self.assertIn("HTTP 302", report["error"])
        self.assertEqual(report["class_a_requests"], 1)

    def test_max_class_a_cap_stops_without_an_unbudgeted_request(self):
        second = self.segkey(1, 90)
        self.s3.put(second, self.make_segment(1, 90))
        store = base.osw.Store(self.s3, max_class_a=2)
        sweeper = base.osw.Sweeper(
            store, base.PREFIX, "fence", base.PASSWORD, master_key=base.MASTER)
        report = sweeper.run(enabled=True, apply=True)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "class_a_budget_exhausted")
        self.assertEqual(report["exit_code"], 7)
        self.assertEqual(report["class_a_requests"], 2)
        self.assertEqual(report["deleted"], [])
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.s3.calls))

    def test_compacted_rewrite_aborts_and_compacted_objects_are_never_deleted(self):
        self.snapshots()
        manifest = self.s3.data(self.manifests()[-1])
        parsed = base.fmt.parse_manifest(manifest)
        compacted = f"{base.DS}compacted/{parsed['ssts'][0]}.sst"
        self.s3.put(base.DS + "compacted/stale-writer.sst", b"unreferenced")
        before = self.s3.contents()

        def rewrite(_):
            self.s3.put(compacted, self.make_sst([base.counter(1, 999)]))

        report = self.run_sweep(apply=True, before_delete=rewrite)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "concurrent_change", report)
        self.assertEqual(report["deleted"], [])
        self.assertEqual(self.s3.contents()[base.DS + "compacted/stale-writer.sst"],
                         before[base.DS + "compacted/stale-writer.sst"])
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_candidate_referenced_by_reread_manifest_is_kept(self):
        def publish(_):
            self.publish_manifest(rows=[base.extent(1, 5)])

        report = self.run_sweep(apply=True, before_delete=publish)
        self.assertFalse(report["ok"], report)
        self.assertEqual(report["reason"], "concurrent_change", report)
        self.assertEqual(report["kept"][base.ORPHAN], "referenced")
        self.assertEqual(report["deleted"], [])
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_cryptography_major_version_and_metadata_fallback(self):
        import cryptography
        for version in ("44", "44.0.0", "44.0.1", " 45.0.0rc1"):
            with self.subTest(version=version), mock.patch.object(cryptography, "__version__", version), \
                    mock.patch.object(base.fmt.importlib.metadata, "version", return_value="43.0.0"):
                base.fmt.dependencies()
        with mock.patch.object(cryptography, "__version__", None), \
                mock.patch.object(base.fmt.importlib.metadata, "version", return_value="44.0.0"):
            base.fmt.dependencies()

    def test_old_or_missing_cryptography_rejected_before_storage_requests(self):
        cases = (
            ("43.0.0", None),
            ("43.9.0rc1", None),
            ("44.0.0rc1", None),
            ("44.0.0.dev1", None),
            (None, ModuleNotFoundError("No module named cryptography")),
        )
        for version, missing in cases:
            with self.subTest(version=version, missing=missing is not None):
                self.s3.calls.clear()
                if version is not None:
                    patchers = [mock.patch("cryptography.__version__", version)]
                else:
                    real_import = builtins.__import__

                    def import_without_crypto(name, *args, **kwargs):
                        if name == "cryptography" or name.startswith("cryptography."):
                            raise missing
                        return real_import(name, *args, **kwargs)

                    patchers = [
                        mock.patch.object(base.fmt.importlib.metadata, "version",
                                          side_effect=base.fmt.importlib.metadata.PackageNotFoundError),
                        mock.patch("builtins.__import__", side_effect=import_without_crypto),
                    ]
                with patchers[0]:
                    if len(patchers) == 1:
                        report = self.run_sweep(apply=True)
                    else:
                        with patchers[1]:
                            report = self.run_sweep(apply=True)
                self.assertFalse(report["ok"], report)
                self.assertEqual(report["reason"], "sweeper_unavailable")
                self.assertEqual(report["exit_code"], 3)
                self.assertIn("cryptography>=44", report["error"])
                self.assertEqual(self.s3.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
