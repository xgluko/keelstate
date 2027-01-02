#!/usr/bin/env python3
"""Property tests for sweeper safety, clock skew and budget floors (local fakes only)."""
from __future__ import annotations

import datetime
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import time
import unittest
from urllib.parse import unquote
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import test_orphan_sweeper as base  # noqa: E402
import rpo_policy as rp  # noqa: E402

RECONCILE = HERE.parent / "fleet" / "keelstate-budget-reconcile.py"


def qcopies(s3):
    return sorted(k for k in s3.objects if "orphan-quarantine" in k)


class SweeperProperties(unittest.TestCase):
    setUpClass = classmethod(base.OrphanSweeperTests.setUpClass.__func__)
    tearDownClass = classmethod(base.OrphanSweeperTests.tearDownClass.__func__)
    setUp = base.OrphanSweeperTests.setUp
    sweeper = base.OrphanSweeperTests.sweeper
    make_segment = base.OrphanSweeperTests.make_segment
    pitr = base.OrphanSweeperTests.pitr

    def run_sweep(self, **kw):
        args = dict(enabled=True)
        args.update(kw)
        return self.sweeper().run(**args)

    def test_random_ages_and_epochs_never_delete_protected_segments(self):
        rng = random.Random(20270102)
        for _ in range(12):
            self.setUp()
            protected = {}
            for i in range(rng.randint(1, 5)):
                kind = rng.choice(["young", "current", "future", "bad"])
                if kind == "young":
                    key = base.segkey(1, 40 + i)
                    self.s3.put(key, self.make_segment(1, 40 + i), age=rng.randint(0, 599))
                elif kind == "current":
                    key = base.segkey(4, 50 + i)
                    self.s3.put(key, self.make_segment(4, 50 + i))
                elif kind == "future":
                    key = base.segkey(9, 60 + i)
                    self.s3.put(key, self.make_segment(9, 60 + i))
                else:
                    key = base.segkey(1, 70 + i)
                    self.s3.put(key, self.make_segment(1, 71 + i))  # footer names another id
                protected[key] = self.s3.data(key)
            referenced = {k: v for k, v in self.s3.contents().items()
                          if "/segments/" in k and k.startswith(base.DS) and k != base.ORPHAN}
            r = self.run_sweep(apply=True)
            self.assertTrue(r["ok"], r)
            for k, v in {**protected, **referenced}.items():
                self.assertEqual(self.s3.objects.get(k, {}).get("data"), v, k)
            for d in r["deleted"]:
                self.assertNotIn(d["key"], protected)

    def test_clock_ahead_never_deletes_segment_within_grace(self):
        for ahead in (121, 600, 7200, 86400):
            for age in (0, 60, 300, 3000):
                self.setUp()
                self.s3.put(base.ORPHAN, self.s3.data(base.ORPHAN), age=age)
                data = self.s3.data(base.ORPHAN)
                r = self.sweeper(clock=lambda a=ahead: time.time() + a).run(enabled=True, apply=True)
                self.assertEqual(self.s3.objects.get(base.ORPHAN, {}).get("data"), data,
                                 (ahead, age, r))
                self.assertEqual(r["deleted"], [])

    def test_clock_behind_is_conservative(self):
        self.s3.put(base.ORPHAN, self.s3.data(base.ORPHAN), age=7200)
        r = self.sweeper(clock=lambda: time.time() - 7000).run(enabled=True, apply=True)
        self.assertTrue(r["ok"], r)
        self.assertIn(base.ORPHAN, self.s3.objects)

    def test_clock_ahead_never_expires_fresh_quarantine(self):
        r = self.run_sweep(apply=True)
        self.assertEqual(len(r["deleted"]), 1, r)
        before = qcopies(self.s3)
        self.assertTrue(before)
        for ahead in (600, 7200, 86400 * 3):
            r2 = self.sweeper(clock=lambda a=ahead: time.time() + a).run(enabled=True, apply=True)
            self.assertEqual(r2["quarantine_expired"], [], (ahead, r2))
            self.assertEqual(qcopies(self.s3), before)
        self.assertFalse(any("orphan-sweep-clock" in k for k in self.s3.objects))

    def test_dry_run_never_writes_even_with_skewed_clock(self):
        before = self.s3.contents()
        r = self.sweeper(clock=lambda: time.time() + 7200).run(enabled=True)
        self.assertTrue(r["dry_run"])
        self.assertEqual(self.s3.contents(), before)
        self.assertFalse(any(c[0] in ("PUT", "DELETE") for c in self.s3.calls))

    def test_small_skew_within_tolerance_still_sweeps(self):
        r = self.sweeper(clock=lambda: time.time() + 30).run(enabled=True, apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual([d["key"] for d in r["deleted"]], [base.ORPHAN])



    def rewrite_listing(self, transform):
        original = self.s3.request

        def request(method, key="", body=b"", query=None, extra_headers=None, **kwargs):
            st, etag, data = original(method, key, body=body, query=query,
                                      extra_headers=extra_headers, **kwargs)
            if method == "GET" and (query or {}).get("list-type") == "2" and st == 200:
                root = ET.fromstring(data)
                ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
                for item in root.findall(ns + "Contents"):
                    transform(item, item.find(ns + "LastModified"), item.findtext(ns + "Key"))
                data = ET.tostring(root)
            return st, etag, data

        self.s3.request = request

    def age_quarantine(self):
        for k in qcopies(self.s3):
            self.s3.objects[k]["mtime"] -= datetime.timedelta(hours=2)

    def test_coarse_timestamps_still_allow_normal_deletion_and_expiry(self):
        for seconds in (0, 1, 2, 60):
            self.setUp()

            def coarse(item, lm, key, seconds=seconds):
                dt = self.s3.objects[key]["mtime"]
                if seconds:
                    dt = datetime.datetime.fromtimestamp(
                        int(dt.timestamp()) // seconds * seconds, datetime.timezone.utc)
                lm.text = dt.isoformat()

            self.rewrite_listing(coarse)
            r = self.run_sweep(apply=True)
            self.assertTrue(r["ok"], (seconds, r))
            self.assertEqual([d["key"] for d in r["deleted"]], [base.ORPHAN], seconds)
            self.age_quarantine()
            later = self.run_sweep(apply=True)
            self.assertTrue(later["ok"], (seconds, later))
            self.assertEqual(len(later["quarantine_expired"]), 1, (seconds, later))

    def preserve_copy_timestamps(self):
        original = self.s3.request

        def request(method, key="", body=b"", query=None, extra_headers=None, **kwargs):
            result = original(method, key, body=body, query=query,
                              extra_headers=extra_headers, **kwargs)
            headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and "x-amz-copy-source" in headers and result[0] == 200:
                src = unquote(headers["x-amz-copy-source"]).split("/", 2)[2]
                self.s3.objects[key]["mtime"] = self.s3.objects[src]["mtime"]
            return result

        self.s3.request = request

    def test_backend_copy_preserving_source_timestamp(self):
        self.preserve_copy_timestamps()
        r = self.run_sweep(apply=True)
        self.assertTrue(r["ok"], r)
        self.assertEqual([d["key"] for d in r["deleted"]], [base.ORPHAN])
        self.setUp()
        self.preserve_copy_timestamps()
        self.s3.put(base.ORPHAN, self.s3.data(base.ORPHAN), age=300)
        before = self.s3.data(base.ORPHAN)
        r = self.sweeper(clock=lambda: time.time() + 7200).run(enabled=True, apply=True)
        self.assertEqual(r.get("reason"), "clock_skew", r)
        self.assertEqual(self.s3.data(base.ORPHAN), before)

    def test_missing_or_malformed_timestamps_never_delete(self):
        for value in (None, "", "not-a-time"):
            for scope in ("all", "copy", "fresh"):
                self.setUp()
                before = self.s3.data(base.ORPHAN)

                def missing(item, lm, key, value=value, scope=scope):
                    target = (scope == "all"
                              or (scope == "copy" and "orphan-quarantine/" in key
                                  and not key.endswith((".verified", ".retained")))
                              or (scope == "fresh" and "orphan-quarantine/" in key))
                    if target:
                        if value is None:
                            item.remove(lm)
                        else:
                            lm.text = value

                self.rewrite_listing(missing)
                r = self.run_sweep(apply=True)
                self.assertFalse(r["ok"], (value, scope, r))
                self.assertEqual(self.s3.data(base.ORPHAN), before)

    def test_placeholder_or_missing_timestamp_on_clock_samples(self):
        for value in (None, "", "1970-01-01T00:00:00Z"):
            self.setUp()

            def replace(item, lm, key, value=value):
                if key.endswith(".verified") or "orphan-quarantine/" in key and "." not in key.rsplit("/", 1)[-1]:
                    lm.text = "1970-01-01T00:00:00Z"
                if "orphan-sweep-clock-" in key:
                    if value is None:
                        item.remove(lm)
                    else:
                        lm.text = value

            self.rewrite_listing(replace)
            r = self.run_sweep(apply=True)
            self.assertEqual(r.get("reason"), "clock_skew", (value, r))
            self.assertIn(base.ORPHAN, self.s3.objects)

            self.setUp()
            r = self.run_sweep(apply=True)
            self.assertTrue(r["ok"], r)
            self.age_quarantine()
            before = qcopies(self.s3)
            self.rewrite_listing(replace)
            later = self.run_sweep(apply=True)
            self.assertEqual(later["quarantine_expired"], [], (value, later))
            self.assertEqual(qcopies(self.s3), before)
            self.assertFalse(any("orphan-sweep-clock-" in k for k in self.s3.objects))

    def test_oldest_retained_pitr_snapshot_survives_sweeps_and_restores(self):
        base.OrphanSweeperTests.snapshots(self)
        original = {k: v for k, v in self.s3.contents().items()
                    if k.startswith(base.PREFIX + "pitr/")}
        self.assertTrue(original)
        for k in original:
            self.s3.objects[k]["mtime"] -= datetime.timedelta(days=40)
        skewed = self.sweeper(clock=lambda: time.time() + 7200).run(enabled=True, apply=True)
        self.assertEqual(skewed.get("reason"), "clock_skew", skewed)
        for _ in range(3):
            r = self.run_sweep(apply=True)
            self.assertTrue(r["ok"], r)
            self.assertEqual(r["pitr_snapshots"], 2)
            self.age_quarantine()
        self.assertEqual({k: v for k, v in self.s3.contents().items()
                          if k.startswith(base.PREFIX + "pitr/")}, original)
        restored = Path(self.tmp.name) / "restored-oldest"
        base.OrphanSweeperTests.pitr(self).restore("1", to_dir=str(restored))
        self.assertEqual((restored / "data.txt").read_bytes(), b"historical snapshot content\n")


class BudgetProperties(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        d = Path(self.tmp.name)
        self.out = d / "cf.json"
        self.manifest = d / "m.json"
        self.manifest.write_text('{"datasets": []}')

    def reconcile(self, a, b, *extra):
        p = subprocess.run([sys.executable, str(RECONCILE), "--out", str(self.out),
                            "--manifest", str(self.manifest), "--cf-class-a", str(a),
                            "--cf-class-b", str(b), *extra], capture_output=True, text=True, timeout=30,
                           env=self.env())
        return p.returncode

    def env(self):
        e = {k: v for k, v in os.environ.items() if k not in ("GRAIL_BUNDLE", "CF_API_TOKEN")}
        d = Path(self.tmp.name)
        e.update(KEELSTATE_STATE_DIR=str(d / "state"), KEELSTATE_LEDGER_GLOBS=str(d / "ledgers" / "*.json"))
        return e

    def floor(self):
        rec = json.loads(self.out.read_text())
        return rec["cf_account_class_a"], rec["cf_account_class_b"]

    def test_same_month_floor_is_monotone_under_random_readings(self):
        rng = random.Random(7)
        best = [0, 0]
        for _ in range(40):
            a, b = rng.randint(0, 10**6), rng.randint(0, 10**7)
            self.assertEqual(self.reconcile(a, b), 0)
            best = [max(best[0], a), max(best[1], b)]
            self.assertEqual(list(self.floor()), best)

    def test_unreadable_previous_record_is_not_replaced_by_lower_reading(self):
        for corrupt in ("{corrupt", "[]", '{"ok": true, "month": "%s", "cf_account_class_a": "x"}'
                        % time.strftime("%Y-%m", time.gmtime())):
            self.out.write_text(corrupt)
            self.assertEqual(self.reconcile(10, 10), 2, corrupt)
            self.assertEqual(self.out.read_text(), corrupt)

    def test_corrupt_or_negative_local_ledger_preserves_previous_floor(self):
        self.assertEqual(self.reconcile(900, 900), 0)
        saved = self.out.read_text()
        d = Path(self.tmp.name) / "ledgers"
        d.mkdir()
        m = time.strftime("%Y-%m", time.gmtime())
        for bad in ("{", json.dumps({"months": {m: {"total": {"class_a": -3}}}}), json.dumps([])):
            (d / "r2_usage.json").write_text(bad)
            self.assertEqual(self.reconcile(950, 950), 2, bad)
            self.assertEqual(self.out.read_text(), saved)

    def test_negative_readings_are_rejected(self):
        self.assertEqual(self.reconcile(500, 500), 0)
        saved = self.out.read_text()
        self.assertEqual(self.reconcile(-1, 5), 2)
        self.assertEqual(self.reconcile(5, -1), 2)
        self.assertEqual(self.reconcile(5, 5, "--cf-storage-bytes", "-1"), 2)
        self.assertEqual(self.out.read_text(), saved)

    def test_rpo_never_admits_at_or_above_hard_limit_or_on_negative_usage(self):
        p = rp.resolve_rpo_config({})
        rng = random.Random(3)
        now = datetime.datetime(2027, 1, 15, 12, tzinfo=datetime.timezone.utc)
        ha, hb = p["class_a_hard_limit"], p["class_b_hard_limit"]
        cases = [(rng.randint(-1000, ha + 1000), rng.randint(-1000, hb + 1000)) for _ in range(300)]
        cases += [(-1, 0), (0, -1), (-10**9, -10**9), (-1, ha), (ha, -1)]
        for a, b in cases:
            r = rp.compute_effective_cadence(a, b, p, now_utc=now, is_priority=rng.random() < 0.5)
            if a < 0 or b < 0 or a >= ha or b >= hb:
                self.assertFalse(r["admitted"], (a, b, r))
            else:
                self.assertTrue(r["admitted"], (a, b))
                self.assertGreaterEqual(r["effective_interval_secs"], p["min_interval_secs"])

    def test_rpo_interval_never_shrinks_as_usage_grows(self):
        p = rp.resolve_rpo_config({})
        now = datetime.datetime(2027, 1, 20, 12, tzinfo=datetime.timezone.utc)
        prev = 0
        for a in range(0, p["class_a_hard_limit"], 9973):
            r = rp.compute_effective_cadence(a, 0, p, now_utc=now)
            self.assertGreaterEqual(r["effective_interval_secs"], prev, a)
            prev = r["effective_interval_secs"]


if __name__ == "__main__":
    unittest.main()
