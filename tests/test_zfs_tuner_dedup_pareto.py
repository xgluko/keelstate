"""zfs-tune uses dedup rules schema 3.0 (same decision as zfs-dedup-advisor); pareto_front is callable."""
import json, sys, unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "lib" / "backends"))
import ks_zfs_tuner as t  # noqa: E402
import dedup_advisor as adv  # noqa: E402

ZFS_245 = {"active": "2.4.5", "supports_fast_dedup": True}
ZFS_220 = {"active": "2.2.0", "supports_fast_dedup": False}
PROPS = {"workspace": {"recordsize": "128K"}}
RAM_16G = 16 * 1024 ** 3


def workload(total_mib, ratio, comp=1.35, **extra):
    w = {"total_bytes": int(total_mib * 1024 * 1024), "dedup_ratio_estimate": ratio,
         "estimated_compression_ratio": comp}
    w.update(extra)
    return w


class TunerRulesLoading(unittest.TestCase):
    def test_default_loads_vendored_schema3(self):
        rules = t.load_dedup_rules(None)
        self.assertIn("schema3", rules)
        self.assertEqual(rules["dedup_rules_schema_version"], "3.0")
        self.assertTrue(rules["source"].endswith("dedup_rules.json"))

    def test_shared_dir_schema3(self):
        import tempfile, shutil
        d = Path(tempfile.mkdtemp())
        try:
            shutil.copy(ROOT / "lib" / "backends" / "dedup_rules.json", d / "DEDUP-RULES.json")
            self.assertIn("schema3", t.load_dedup_rules(d))
        finally:
            shutil.rmtree(d)


class TunerSchema3Decision(unittest.TestCase):
    def decide(self, w, ram=RAM_16G, ver=ZFS_245, props=PROPS):
        return t.schema3_dedup_decision(w, props, t.load_dedup_rules(None), ram, ver)

    def test_low_ratio_off(self):
        d = self.decide(workload(512, 1.03))
        self.assertFalse(d["enabled"])
        self.assertIn("ratio_below_threshold", d["reasons"])
        self.assertEqual(d["threshold"], 1.05)

    def test_high_ratio_blake3_without_ram_floor_or_20gb(self):
        # 1 GiB corpus, R=1.5: far below the legacy 20 GB net-saved gate, still enabled by schema 3.0.
        d = self.decide(workload(1024, 1.5), ram=4 * 1024 ** 3)
        self.assertTrue(d["enabled"], d)
        self.assertEqual(d["reasons"], [])
        self.assertEqual(d["rules_schema"], "3.0")

    def test_threshold_depends_on_recordsize(self):
        d = self.decide(workload(1024, 1.09), props={"workspace": {"recordsize": "16K"}})
        self.assertEqual(d["threshold"], 1.10)
        self.assertIn("ratio_below_threshold", d["reasons"])
        d = self.decide(workload(1024, 1.09), props={"workspace": {"recordsize": "32K"}})
        self.assertEqual(d["threshold"], 1.08)
        self.assertTrue(d["enabled"], d)

    def test_ddt_ram_limit(self):
        d = self.decide(workload(1024 * 64, 1.5), ram=64 * 1024 ** 2)
        self.assertFalse(d["enabled"])
        self.assertIn("ddt_ram_limit", d["reasons"])

    def test_fast_dedup_unavailable(self):
        d = self.decide(workload(1024, 1.5), ver=ZFS_220)
        self.assertFalse(d["enabled"])
        self.assertIn("fast_dedup_unavailable", d["reasons"])

    def test_unmeasured_off(self):
        w = workload(1024, 1.5)
        del w["dedup_ratio_estimate"]
        d = self.decide(w)
        self.assertFalse(d["enabled"])
        self.assertEqual(d["reasons"], ["not_measured"])

    def test_net_saving_below_minimum(self):
        d = self.decide(workload(1, 1.5))
        self.assertFalse(d["enabled"])
        self.assertIn("net_saving_below_minimum", d["reasons"])

    def test_same_decision_as_advisor(self):
        """Feed the advisor's own estimates into both paths; decisions and reasons must agree."""
        cases = [
            ({f"h{i}": (4, 100000) for i in range(200)}, 131072, RAM_16G, "2.4.5", True),
            ({**{f"h{i}": (1, 100000) for i in range(1000)}, "d": (2, 100000)}, 131072, RAM_16G, "2.4.5", True),
            ({f"h{i}": (3, 20000) for i in range(10)}, 131072, RAM_16G, "2.4.5", True),
            ({f"h{i}": (2, 12000) for i in range(300)}, 16384, RAM_16G, "2.4.5", True),
            ({f"h{i}": (4, 100000) for i in range(200)}, 131072, 1024 ** 2, "2.4.5", True),
            ({f"h{i}": (4, 100000) for i in range(200)}, 131072, RAM_16G, "2.2.6", True),
        ]
        for blocks, rs, ram, ver, fast in cases:
            o = SimpleNamespace(recordsize=rs, host_ram=ram, openzfs_version=ver, fast_dedup=fast,
                                block_cloning=True, min_saved_bytes=1048576, replicated=False, reflink_writer=True)
            ds = adv.Dataset(0, ["d"], 1.0, "full")
            ds.files, ds.files_done, ds.blocks = [1], 1, dict(blocks)
            scanner = SimpleNamespace(o=o, inventory_complete=True)
            scanner.estimate = lambda d: adv.Scanner.estimate(scanner, d)
            res = adv.Scanner.result(scanner, ds)["analysis"]
            e = adv.Scanner.estimate(scanner, ds)
            shared = adv.dedup_rules_decision(
                measured=res["measured"], ratio=e["total"] / e["unique"] if e["unique"] else 1.0,
                saved=e["saved"], count=e["count"], recordsize=rs, host_ram=ram,
                openzfs_version=ver, fast_dedup=fast)
            self.assertEqual(shared["dedup"], res["rules_dedup"])
            self.assertEqual([r for r in shared["reasons"]], [r for r in res["reasons"] if r != "below_min_saved_bytes"])


class BuildPlanDedup(unittest.TestCase):
    def test_plan_reports_schema3(self):
        probe = t.probe_host()
        plan = t.build_plan(probe)
        dd = plan["dedup_decision"]
        self.assertEqual(dd.get("rules_schema"), "3.0")
        self.assertIn("threshold", dd)
        self.assertTrue(plan["inputs"]["dedup_rules_source"].endswith("dedup_rules.json"))


def cand(space, rd, mx):
    return {"space_saved_pct": space, "read": {"median_delta_pct": rd}, "mixed_rw": {"median_delta_pct": mx}}


class ParetoFront(unittest.TestCase):
    def test_tradeoff_points_kept_and_dominated_removed(self):
        lz4, zstd, worse = cand(0.0, 0.0, 0.0), cand(17.5, -68.0, -60.0), cand(-1.0, -70.0, -70.0)
        self.assertEqual(t.pareto_front([lz4, zstd, worse]), [lz4, zstd])

    def test_identical_scores_all_kept(self):
        a, b = cand(0.0, 0.0, 0.0), cand(0.0, 0.0, 0.0)
        self.assertEqual(t.pareto_front([a, b]), [a, b])

    def test_worst_of_read_and_mixed_is_used(self):
        a, b = cand(5.0, 10.0, -5.0), cand(4.0, -1.0, -1.0)
        self.assertEqual(t.pareto_front([a, b]), [a, b])
        c = cand(6.0, -0.5, -0.5)
        self.assertEqual(t.pareto_front([a, b, c]), [c])

    def test_empty(self):
        self.assertEqual(t.pareto_front([]), [])


if __name__ == "__main__":
    unittest.main()
