#!/usr/bin/env python3
"""Unit tests: the fleet sync daemon takes its priority-lane interval from `keelstate cadence --priority`.

Covers parsing of the cadence answer, rc=7 (budget guard pause), fallback to 90 s when cadence is
unavailable, and the daemon wiring in --mode once with a fake grailctl. No FUSE, no network, no R2.

Run: python3 tests/test_priority_cadence.py
"""
import importlib.machinery
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WATCH = ROOT / "fleet" / "keelstate-watch-sync.py"
FAKE = ROOT / "tests" / "regression" / "fake-grailctl"


def load_watch():
    loader = importlib.machinery.SourceFileLoader("keelstate_watch_sync", str(WATCH))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


W = load_watch()


def cadence(interval=30, debounce=10, max_dirty=30, admitted=True, tier="normal"):
    return {"ok": True, "cadence": {"admitted": admitted, "tier": tier, "effective_interval_secs": interval,
                                    "effective_debounce_secs": debounce, "effective_max_dirty_age_secs": max_dirty}}


class ParseCadence(unittest.TestCase):
    def test_normal_30s(self):
        r = W.parse_cadence_result(0, cadence())
        self.assertEqual(r["status"], "ok")
        self.assertEqual((r["interval_secs"], r["debounce_secs"], r["max_dirty_age_secs"]), (30, 10, 30))

    def test_stretched_by_budget_guard(self):
        r = W.parse_cadence_result(0, cadence(interval=60, debounce=20, max_dirty=60, tier="guarded"))
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["interval_secs"], 60)
        self.assertEqual(r["tier"], "guarded")

    def test_rc7_pauses(self):
        r = W.parse_cadence_result(7, {"ok": True, "cadence": {"admitted": False, "reason": "hard_limit_reached",
                                                              "effective_interval_secs": None}})
        self.assertEqual(r["status"], "paused")

    def test_admitted_false_pauses_even_with_rc0(self):
        self.assertEqual(W.parse_cadence_result(0, cadence(admitted=False))["status"], "paused")

    def test_unavailable_cases(self):
        for rc, data in ((2, {"ok": False}), (1, {}), (124, {}), (0, {"ok": True}),
                         (0, {"ok": True, "cadence": {"admitted": True, "effective_interval_secs": None}}),
                         (0, {"ok": True, "cadence": {"admitted": True, "effective_interval_secs": "x"}}),
                         (0, {"raw_stdout": "not json"})):
            with self.subTest(rc=rc, data=data):
                self.assertEqual(W.parse_cadence_result(rc, data)["status"], "unavailable")

    def test_fallback_is_90s(self):
        fb = W.fallback_priority_cadence("cadence_rc=2")
        self.assertEqual((fb["interval_secs"], fb["debounce_secs"], fb["max_dirty_age_secs"]), (90, 30, 90))


class DaemonOnce(unittest.TestCase):
    def setUp(self):
        self.d = Path(tempfile.mkdtemp(prefix="ks-prio-"))
        self.src = self.d / "src"; self.src.mkdir()
        (self.src / "a.txt").write_text("v1")
        self.mnt = self.d / "mnt"; (self.mnt / "ds1" / "data").mkdir(parents=True)
        self.mf = self.d / "manifest.json"
        self.mf.write_text(json.dumps({"filter_rules": {}, "datasets": [{
            "dataset_id": "ds1", "priority": True, "total_files": 1,
            "sources": [{"path": str(self.src), "dest_rel": "ws", "filter_profile": "working_data"}]}]}))
        self.cfg = self.d / "config.json"; self.cfg.write_text(json.dumps({"host_id": "host-a"}))
        self.state = self.d / "state.json"
        self.log = self.d / "calls.log"
        self.ctl = self.d / "ctl.json"

    def run_once(self, ctl, *extra):
        self.ctl.write_text(json.dumps(ctl))
        env = dict(os.environ, GRAIL_BUNDLE="dummy:dummy:" + "x" * 48, GRAIL_HOST_ID="host-a",
                   FAKE_LOG=str(self.log), FAKE_CTL=str(self.ctl),
                   KEELSTATE_STATE_DIR=str(self.d / "statedir"))
        p = subprocess.run([sys.executable, str(WATCH), "--manifest", str(self.mf), "--config", str(self.cfg),
                            "--target-root", str(self.mnt), "--state-file", str(self.state), "--grailctl", str(FAKE),
                            "--migrate-script", str(ROOT / "fleet" / "keelstate-migrate.py"), "--pp-bin", "/bin/false",
                            "--mode", "once", *extra], env=env, capture_output=True, text=True, timeout=120)
        st = json.loads(self.state.read_text()) if self.state.exists() else {}
        calls = [json.loads(l) for l in self.log.read_text().splitlines()] if self.log.exists() else []
        return p, st, calls

    def test_cadence_answer_is_recorded(self):
        p, st, calls = self.run_once({"cadence": "ok", "cadence_interval": 45})
        self.assertEqual(st["priority_cadence"]["status"], "ok", p.stdout + p.stderr)
        self.assertEqual(st["priority_cadence"]["interval_secs"], 45)
        c = [x for x in calls if x and x[0] == "cadence"]
        self.assertTrue(c and "--priority" in c[0], calls)

    def test_cadence_unavailable_falls_back_to_90(self):
        p, st, calls = self.run_once({"cadence": "missing"})
        pc = st["priority_cadence"]
        self.assertEqual(pc["status"], "fallback", p.stdout + p.stderr)
        self.assertEqual(pc["interval_secs"], 90)

    def test_cadence_garbage_falls_back_to_90(self):
        p, st, calls = self.run_once({"cadence": "garbage"})
        self.assertEqual(st["priority_cadence"]["status"], "fallback")
        self.assertEqual(st["priority_cadence"]["interval_secs"], 90)

    def test_rc7_pauses_priority_dataset(self):
        p, st, calls = self.run_once({"cadence": "pause"})
        self.assertEqual(st["priority_cadence"]["status"], "paused", p.stdout + p.stderr)
        out = json.loads(p.stdout)
        self.assertEqual(out["results"][0]["action"], "skipped_priority_cadence_paused")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([x for x in calls if x and x[0] in ("promote", "flush")], calls)

    def test_explicit_interval_skips_cadence(self):
        p, st, calls = self.run_once({"cadence": "ok"}, "--priority-interval-secs", "90")
        self.assertEqual(st["priority_cadence"]["status"], "fixed")
        self.assertEqual(st["priority_cadence"]["interval_secs"], 90)
        self.assertFalse([x for x in calls if x and x[0] == "cadence"], calls)

    def test_real_keelstate_cadence_default_is_30(self):
        env = dict(os.environ, KEELSTATE_STATE_DIR=str(self.d / "statedir2"))
        p = subprocess.run([str(ROOT / "bin" / "keelstate"), "cadence", "--priority", "--config", str(self.cfg),
                            "--registry-dir", str(self.d / "reg"), "--fleet-class-a", "0", "--fleet-class-b", "0",
                            "--json"], env=env, capture_output=True, text=True, timeout=60)
        r = W.parse_cadence_result(p.returncode, json.loads(p.stdout))
        self.assertEqual(r["status"], "ok", p.stdout + p.stderr)
        self.assertEqual(r["interval_secs"], 30)


if __name__ == "__main__":
    unittest.main(verbosity=2)
