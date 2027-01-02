"""Scorecard harness (bench/): cache-state symmetry, AB/BA order, scoring rules, verdict JSON."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
BENCH = ROOT / "bench"
sys.path.insert(0, str(BENCH))
import cachestate  # noqa: E402
import score  # noqa: E402
import scorecard  # noqa: E402


def make_tree(dst):
    dst = Path(dst)
    (dst / "bin").mkdir(parents=True)
    (dst / "lib").mkdir()
    for rel in ("bin/grailctl", "bin/keelstate", "bin/bot-ws", "bin/keelstate-history"):
        if (ROOT / rel).exists():
            shutil.copy2(ROOT / rel, dst / rel)
    for lib in (ROOT / "lib").glob("*.py"):
        shutil.copy2(lib, dst / "lib" / lib.name)
    return dst


class CacheStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-cachestate-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.a = make_tree(self.tmp / "a")
        self.b = make_tree(self.tmp / "b")

    def test_cached_is_symmetric_and_includes_grailctl_launcher(self):
        ia = cachestate.apply(self.a, "cached")
        ib = cachestate.apply(self.b, "cached")
        self.assertGreater(ia["cached_files"], 0)
        self.assertEqual(ia["files"], ib["files"])
        self.assertTrue(any(f.startswith("bin/__pycache__/grailctl") for f in ia["files"]), ia["files"])
        self.assertTrue(any("grailctl_cli" in f for f in ia["files"]), ia["files"])

    def test_nocache_clears_stale_cache_on_both_sides(self):
        cachestate.apply(self.a, "cached")
        # Simulate the 0.1.3 incident: a stale cache on one side only.
        self.assertTrue(cachestate.cached_files(self.a))
        self.assertEqual(cachestate.apply(self.a, "nocache")["cached_files"], 0)
        self.assertEqual(cachestate.apply(self.b, "nocache")["cached_files"], 0)

    def test_reapply_is_idempotent(self):
        first = cachestate.apply(self.a, "cached")["files"]
        self.assertEqual(cachestate.apply(self.a, "cached")["files"], first)

    def test_invalid_state_rejected(self):
        with self.assertRaises(ValueError):
            cachestate.apply(self.a, "warm")

    def test_cli(self):
        out = subprocess.run([sys.executable, str(BENCH / "cachestate.py"), str(self.a), "cached"],
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("cached files", out.stdout)


def write_runs(directory, side, rows, state):
    for i, row in enumerate(rows, 1):
        row = dict(row)
        n = 14 if state == "cached" else 0
        files = ["lib/__pycache__/grailctl_cli.cpython-313.pyc"] if n else []
        row["bytecode_cache"] = dict(cached_files_before=n, cached_files_after=n,
                                     files_before=files, files_after=files,
                                     source_modules=["lib/grailctl_cli"])
        (Path(directory) / f"{side}-r{i}.json").write_text(json.dumps(
            dict(schema_version=1, label=f"{side}-r{i}", cache_state=state, runs=[row])))


BASE = dict(promote_ms=100.0, seq_write_mb_s=50.0, promote_s3_class_a=10, peak_rss_mib=200.0)


class ScoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-score-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def statuses(self, result):
        return {r["metric"]: r["status"] for r in result["metrics"]}

    def test_identical_sides_are_go(self):
        write_runs(self.tmp, "baseline", [BASE] * 3, "cached")
        write_runs(self.tmp, "candidate", [BASE] * 3, "cached")
        res = score.score_dir(self.tmp, min_pairs=1)
        self.assertEqual(res["verdict"], "GO")
        self.assertEqual(res["n_regressions"], 0)
        self.assertEqual(res["cache_state"], "cached")
        self.assertEqual(res["n_metrics"], 4)

    def test_latency_noise_floor_and_throughput_direction(self):
        write_runs(self.tmp, "baseline", [BASE] * 3, "nocache")
        cand = dict(BASE, promote_ms=102.0, seq_write_mb_s=48.0)  # +2% latency, -4% throughput
        write_runs(self.tmp, "candidate", [cand] * 3, "nocache")
        st = self.statuses(score.score_dir(self.tmp, min_pairs=1))
        self.assertEqual(st["promote_ms"], "NOISE/TIE")
        self.assertEqual(st["seq_write_mb_s"], "REGRESSION")
        cand = dict(BASE, promote_ms=104.0, seq_write_mb_s=52.0)
        shutil.rmtree(self.tmp)
        self.tmp.mkdir()
        write_runs(self.tmp, "baseline", [BASE] * 3, "nocache")
        write_runs(self.tmp, "candidate", [cand] * 3, "nocache")
        st = self.statuses(score.score_dir(self.tmp, min_pairs=1))
        self.assertEqual(st["promote_ms"], "REGRESSION")
        self.assertEqual(st["seq_write_mb_s"], "BETTER")

    def test_mad_widens_threshold(self):
        base = [dict(BASE, promote_ms=v) for v in (90.0, 100.0, 110.0)]  # MAD 10 -> 20%
        write_runs(self.tmp, "baseline", base, "cached")
        write_runs(self.tmp, "candidate", [dict(BASE, promote_ms=115.0)] * 3, "cached")
        res = score.score_dir(self.tmp, min_pairs=1)
        row = next(r for r in res["metrics"] if r["metric"] == "promote_ms")
        self.assertAlmostEqual(row["threshold"], 20.0)
        self.assertEqual(row["status"], "NOISE/TIE")

    def test_wire_increase_has_zero_tolerance(self):
        write_runs(self.tmp, "baseline", [BASE] * 3, "cached")
        write_runs(self.tmp, "candidate", [dict(BASE, promote_s3_class_a=11)] * 3, "cached")
        res = score.score_dir(self.tmp, min_pairs=1)
        self.assertEqual(self.statuses(res)["promote_s3_class_a"], "REGRESSION")
        self.assertEqual(res["verdict"], "NO-GO")
        self.assertEqual(res["regressions"], ["promote_s3_class_a"])

    def test_asymmetric_cache_state_is_invalid(self):
        write_runs(self.tmp, "baseline", [BASE] * 2, "cached")
        write_runs(self.tmp, "candidate", [BASE] * 2, "nocache")
        res = score.score_dir(self.tmp, min_pairs=1)
        self.assertEqual(res["verdict"], "INVALID")
        self.assertTrue(res["cache_problems"])

    def test_wire_increase_from_zero_is_serializable_regression(self):
        write_runs(self.tmp, "baseline", [dict(BASE, promote_s3_class_a=0)] * 2, "cached")
        write_runs(self.tmp, "candidate", [dict(BASE, promote_s3_class_a=1)] * 2, "cached")
        res = score.score_dir(self.tmp, min_pairs=1)
        self.assertEqual(self.statuses(res)["promote_s3_class_a"], "REGRESSION")
        json.dumps(res, allow_nan=False)
        self.assertIn("REGRESSION", score.markdown(res))

    def test_exact_three_percent_is_not_a_regression(self):
        write_runs(self.tmp, "baseline", [dict(BASE, promote_ms=1.0)] * 2, "cached")
        write_runs(self.tmp, "candidate", [dict(BASE, promote_ms=1.03)] * 2, "cached")
        self.assertNotEqual(self.statuses(score.score_dir(self.tmp, min_pairs=1))["promote_ms"], "REGRESSION")

    def test_missing_cache_evidence_is_invalid(self):
        write_runs(self.tmp, "baseline", [BASE] * 2, "cached")
        write_runs(self.tmp, "candidate", [BASE] * 2, "cached")
        f = self.tmp / "candidate-r1.json"
        data = json.loads(f.read_text())
        del data["runs"][0]["bytecode_cache"]
        f.write_text(json.dumps(data))
        self.assertEqual(score.score_dir(self.tmp, min_pairs=1)["verdict"], "INVALID")

    def test_unequal_repeat_counts_are_invalid(self):
        write_runs(self.tmp, "baseline", [BASE] * 3, "cached")
        write_runs(self.tmp, "candidate", [BASE] * 2, "cached")
        self.assertEqual(score.score_dir(self.tmp, min_pairs=1)["verdict"], "INVALID")

    def test_missing_side_is_invalid(self):
        write_runs(self.tmp, "baseline", [BASE], "cached")
        self.assertEqual(score.score_dir(self.tmp, min_pairs=1)["verdict"], "INVALID")


    def test_cached_module_missing_on_one_side_is_invalid(self):
        write_runs(self.tmp, "baseline", [BASE] * 2, "cached")
        write_runs(self.tmp, "candidate", [BASE] * 2, "cached")
        for f in self.tmp.glob("candidate-r*.json"):
            data = json.loads(f.read_text())
            data["runs"][0]["bytecode_cache"]["source_modules"] = ["lib/grailctl_cli", "lib/pitr_lib"]
            f.write_text(json.dumps(data))
        res = score.score_dir(self.tmp, min_pairs=1)
        self.assertEqual(res["verdict"], "INVALID")

    def test_candidate_only_metric_is_invalid(self):
        write_runs(self.tmp, "baseline", [BASE] * 2, "cached")
        write_runs(self.tmp, "candidate", [dict(BASE, new_s3_class_a=1)] * 2, "cached")
        self.assertEqual(score.score_dir(self.tmp, min_pairs=1)["verdict"], "INVALID")


class HarnessTests(unittest.TestCase):
    def test_ab_ba_order(self):
        self.assertEqual(scorecard.pair_order(1), ["baseline", "candidate"])
        self.assertEqual(scorecard.pair_order(2), ["candidate", "baseline"])
        self.assertEqual(scorecard.pair_order(3), ["baseline", "candidate"])

    def test_help_starts_without_lab_dependencies(self):
        for script in ("scorecard.py", "rust_vs_python.py", "workload.py", "score.py"):
            out = subprocess.run([sys.executable, str(BENCH / script), "--help"],
                                 capture_output=True, text=True, timeout=30)
            self.assertEqual(out.returncode, 0, script + out.stderr)

    def test_cache_state_is_required_for_scorecard(self):
        out = subprocess.run([sys.executable, str(BENCH / "scorecard.py"), "--baseline", ".",
                              "--candidate", ".", "--out", os.devnull], capture_output=True, text=True)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("--cache-state", out.stderr)

    def test_no_absolute_box_paths(self):
        for path in list(BENCH.glob("*.py")) + list(BENCH.glob("*.md")):
            text = path.read_text()
            for needle in ("/workspace", "/tmp/ks-home", "/home/box"):
                self.assertNotIn(needle, text, f"{path.name} contains {needle}")

    def test_workload_records_cache_state_option(self):
        out = subprocess.run([sys.executable, str(BENCH / "workload.py"), "--help"],
                             capture_output=True, text=True)
        self.assertIn("--cache-state", out.stdout)


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-calib-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def write_pairs(self, base_rows, cand_rows, state="cached"):
        write_runs(self.tmp, "baseline", base_rows, state)
        write_runs(self.tmp, "candidate", cand_rows, state)

    def status(self, res, metric):
        return next(r["status"] for r in res["metrics"] if r["metric"] == metric)

    def test_default_min_pairs_is_ten(self):
        self.assertEqual(score.MIN_PAIRS, 10)
        self.write_pairs([BASE] * 4, [BASE] * 4)
        res = score.score_dir(self.tmp)
        self.assertEqual(res["verdict"], "INCONCLUSIVE")
        self.assertEqual(res["n_pairs"], 4)

    def test_consistent_slowdown_is_confirmed(self):
        base = [dict(BASE, promote_ms=100.0 + i % 3) for i in range(10)]
        cand = [dict(BASE, promote_ms=120.0 + i % 3) for i in range(10)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        self.assertEqual(self.status(res, "promote_ms"), "REGRESSION")
        self.assertEqual(res["verdict"], "NO-GO")
        paired = next(r["paired"] for r in res["metrics"] if r["metric"] == "promote_ms")
        self.assertEqual(paired["pairs_candidate_worse"], 10)
        self.assertLess(paired["sign_test_p"], 0.01)

    def test_pooled_flag_without_paired_support_is_unconfirmed(self):
        # One huge candidate outlier moves the pooled median? No: use wire counts where
        # the pooled median rises although most pairs are ties or better.
        base = [dict(BASE, flush_s3_class_b=v) for v in (10, 10, 10, 10, 10, 12, 12, 12, 12, 12)]
        cand = [dict(BASE, flush_s3_class_b=v) for v in (10, 10, 10, 10, 12, 12, 12, 12, 12, 12)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        row = next(r for r in res["metrics"] if r["metric"] == "flush_s3_class_b")
        self.assertEqual(row["threshold_status"], "REGRESSION")
        self.assertEqual(row["status"], "UNCONFIRMED")
        self.assertEqual(res["verdict"], "GO")

    def test_consistent_wire_increase_is_confirmed(self):
        base = [dict(BASE, flush_s3_class_b=10) for _ in range(10)]
        cand = [dict(BASE, flush_s3_class_b=11) for _ in range(10)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        self.assertEqual(self.status(res, "flush_s3_class_b"), "REGRESSION")
        self.assertEqual(res["verdict"], "NO-GO")

    def test_startup_sweep_split_is_not_counted(self):
        base = [dict(BASE, cold_promote_s3_class_a=110, cold_plus_sweep_s3_class_a=281) for _ in range(10)]
        cand = [dict(BASE, cold_promote_s3_class_a=120, cold_plus_sweep_s3_class_a=281) for _ in range(10)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        self.assertEqual(self.status(res, "cold_promote_s3_class_a"), "SPLIT")
        self.assertEqual(res["verdict"], "GO")

    def test_split_not_applied_when_total_increases_in_some_pairs(self):
        base = [dict(BASE, cold_promote_s3_class_a=110, cold_plus_sweep_s3_class_a=281) for _ in range(10)]
        cand = [dict(BASE, cold_promote_s3_class_a=120,
                     cold_plus_sweep_s3_class_a=285 if i < 4 else 281) for i in range(10)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        self.assertEqual(self.status(res, "cold_promote_s3_class_a"), "REGRESSION")
        self.assertEqual(res["verdict"], "NO-GO")

    def test_unequal_repeats_within_pairs_are_invalid(self):
        self.write_pairs([BASE] * 10, [BASE] * 10)
        f = self.tmp / "candidate-r1.json"
        data = json.loads(f.read_text())
        data["runs"].append(data["runs"][0])
        f.write_text(json.dumps(data))
        g = self.tmp / "baseline-r2.json"
        data = json.loads(g.read_text())
        data["runs"].append(data["runs"][0])
        g.write_text(json.dumps(data))
        self.assertEqual(score.score_dir(self.tmp)["verdict"], "INVALID")

    def test_startup_total_increase_is_still_a_regression(self):
        base = [dict(BASE, cold_promote_s3_class_a=110, cold_plus_sweep_s3_class_a=281) for _ in range(10)]
        cand = [dict(BASE, cold_promote_s3_class_a=120, cold_plus_sweep_s3_class_a=291) for _ in range(10)]
        self.write_pairs(base, cand)
        res = score.score_dir(self.tmp)
        self.assertEqual(self.status(res, "cold_promote_s3_class_a"), "REGRESSION")
        self.assertEqual(self.status(res, "cold_plus_sweep_s3_class_a"), "REGRESSION")
        self.assertEqual(res["verdict"], "NO-GO")


if __name__ == "__main__":
    unittest.main()
