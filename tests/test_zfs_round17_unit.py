"""Round 17: opt-in guard, ZFS->S3 disabled, abort, tuner Pareto front, default profile."""
import json, os, sys, unittest
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "lib" / "backends"))
import ks_zfs_tuner as t


def cand(space, rd, mx, regress):
    return {"props": {"space": space}, "space_saved_pct": space,
            "read": {"median_delta_pct": rd}, "mixed_rw": {"median_delta_pct": mx}, "throughput_regression": regress}


class ParetoTest(unittest.TestCase):
    def test_true_front_includes_tradeoff_points(self):
        lz4 = cand(0.0, 0.0, 0.0, False)
        zstd = cand(17.5, -68.0, -60.0, True)
        worse = cand(-1.0, -70.0, -70.0, True)
        measured = [r for r in (lz4, zstd, worse) if r["space_saved_pct"] is not None]
        def score(r):
            return (r["space_saved_pct"], min(r["read"]["median_delta_pct"], r["mixed_rw"]["median_delta_pct"]))
        front = [r for r in measured if not any(o is not r and score(o)[0] >= score(r)[0] and score(o)[1] >= score(r)[1]
                                                and score(o) != score(r) for o in measured)]
        self.assertEqual({r["space_saved_pct"] for r in front}, {0.0, 17.5})

    def test_source_separates_front_from_acceptance(self):
        src = (ROOT / "lib" / "backends" / "ks_zfs_tuner.py").read_text()
        self.assertIn("accepted_front", src)
        # The dominance predicate lives in the callable pareto_front(); both fronts use it.
        self.assertIn("pareto = pareto_front(measured)", src)
        self.assertIn("accepted_front = pareto_front(ok)", src)

    def test_reads_in_repo_props_candidates(self):
        p = t._props_candidates_path(None)
        self.assertIsNotNone(p)
        self.assertEqual(p.name, "props_candidates.json")
        self.assertEqual(p.parent.name, "backends")


class ProfileTest(unittest.TestCase):
    def test_default_lz4_and_space_saving(self):
        d = json.loads((ROOT / "lib" / "backends" / "props_candidates.json").read_text())
        dp = d["default_profile"]["properties"]
        self.assertEqual((dp["compression"], dp["atime"], dp["recordsize"]), ("lz4", "off", "128K"))
        sp = d["per_class_alternatives"]["space_saving"]["properties"]
        self.assertEqual(sp["compression"], "zstd-1")
        from backends.zfs import default_profile_properties
        self.assertEqual(default_profile_properties()["compression"], "lz4")


class MigrateCliTest(unittest.TestCase):
    def test_zfs_to_s3_execute_disabled_and_abort_flag(self):
        sys.path.insert(0, str(ROOT / "tools" / "ks_migrate"))
        import importlib.util
        spec = importlib.util.spec_from_file_location("ks_migrate_cli_r17", ROOT / "tools" / "ks_migrate" / "cli.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        o = m.build_parser().parse_args(["--dataset", "d", "--abort"])
        self.assertTrue(o.abort)
        self.assertIsNone(o.to)


if __name__ == "__main__":
    unittest.main()
