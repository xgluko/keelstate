#!/usr/bin/env python3
"""Regressions for independent review findings in the RPO budget guard."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lib"))
import rpo_policy as rp

UTC = datetime.timezone.utc


class ReviewRegressions(unittest.TestCase):
    def setUp(self):
        self.saved = {k: v for k, v in os.environ.items() if k.startswith("GRAIL_")}
        for k in self.saved:
            del os.environ[k]
        self.p = rp.resolve_rpo_config({})

    def tearDown(self):
        os.environ.update(self.saved)

    def calc(self, a=0, b=0, day=16, p=None, priority=True):
        return rp.compute_effective_cadence(a, b, p or self.p, is_priority=priority,
                                            now_utc=datetime.datetime(2026, 4, day, tzinfo=UTC))

    def test_monotonic_across_targets(self):
        for priority in (True, False):
            for day in (2, 6, 16, 28):
                for cls in ("a", "b"):
                    prev = 0
                    points = sorted(set([i * 10000 for i in range(95)] + [399999, 400000, 499999, 500000, 500001]))
                    for n in points:
                        c = self.calc(n, 0, day, priority=priority) if cls == "a" else self.calc(0, n * 10, day, priority=priority)
                        self.assertTrue(c["admitted"])
                        self.assertGreaterEqual(c["effective_interval_secs"], prev, (priority, day, cls, n))
                        prev = c["effective_interval_secs"]

    def test_observed_burn_rate(self):
        self.assertGreater(self.calc(50000, day=2)["effective_interval_secs"], 30)
        c = self.calc(0, 4600000, day=11)
        self.assertGreater(c["effective_interval_secs"], 30)

    def test_custom_budgets(self):
        p = rp.resolve_rpo_config({"rpo": {"class_a_free_tier": 250000}})
        self.assertEqual(p["class_a_hard_limit"], 237500)
        self.assertFalse(self.calc(240000, day=28, p=p)["admitted"])
        p = rp.resolve_rpo_config({"budget": {"class_a_hard_limit": 400000}})
        self.assertGreater(self.calc(399999, day=25, p=p)["effective_interval_secs"], 30)
        self.assertFalse(self.calc(400000, day=25, p=p)["admitted"])

    def test_low_headroom_keeps_backoff(self):
        p = rp.resolve_rpo_config({"rpo": {"headroom_factor": 1.0}})
        self.assertLess(p["class_a_target"], p["class_a_hard_limit"])
        tiers = {self.calc(a, day=30, p=p)["tier"] for a in range(0, 950000, 10000)}
        self.assertTrue({"guarded", "throttled", "conserve", "conserve_strict"} <= tiers, tiers)

    def test_timezone_and_normal_lane(self):
        msk = datetime.timezone(datetime.timedelta(hours=3))
        local = datetime.datetime(2026, 4, 1, 1, tzinfo=msk)
        c = rp.compute_effective_cadence(475000, 0, self.p, now_utc=local)
        d = rp.compute_effective_cadence(475000, 0, self.p, now_utc=local.astimezone(UTC))
        self.assertEqual(c, d)
        self.assertEqual(c["utc_month"], "2026-03")
        c = self.calc(650000, day=28, priority=False)
        self.assertEqual(c["tier"], "guarded")
        self.assertGreater(c["effective_interval_secs"], 300)

    def test_default_normal_load(self):
        # 441k Class A per 30 days, sampled halfway through the month.
        self.assertEqual(self.calc(220000, day=16)["effective_interval_secs"], 30)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
