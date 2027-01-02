#!/usr/bin/env python3
"""Regression tests for root dest_rel in pull-back and one-shot budget error reporting."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAILOVER = ROOT / "fleet" / "keelstate-failover.sh"
WATCH = ROOT / "fleet" / "keelstate-watch-sync.py"

WATCH_WRAPPER = r"""
import os, runpy, sys
class Stop(BaseException):
    pass
import time
count = [0]
def sleep(_):
    count[0] += 1
    if count[0] >= 3:
        raise Stop()
    if count[0] == 2:
        # Second and subsequent iterations advance beyond the retry window.
        base = time.time
        time.time = lambda: base() + 301
time.sleep = sleep
sys.argv = sys.argv[1:]
sys.path.insert(0, os.path.dirname(sys.argv[0]))
try:
    runpy.run_path(sys.argv[0], run_name="__main__")
except Stop:
    pass
"""


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="ks-pullback-budget-")
        self.addCleanup(self.tmp.cleanup)
        self.d = Path(self.tmp.name)
        self.live = self.d / "live"
        self.other = self.d / "other"
        self.data = self.d / "remote"
        for p in (self.live, self.other, self.data / "current", self.d / "mnt"):
            p.mkdir(parents=True)
        self.config = self.d / "config.json"
        self.config.write_text(json.dumps({
            "host_id": "test-host",
            "mount_root": str(self.d / "mnt"),
            "r2": {"bucket": "test-bucket", "endpoint": "http://127.0.0.1:1"},
        }))
        self.manifest = self.d / "manifest.json"
        self.manifest.write_text(json.dumps({"datasets": []}))
        self.state = self.d / "state.json"
        self.calls = self.d / "calls.jsonl"
        self.response = self.d / "response.json"
        self.set_usage(2, {"ok": False, "reason": "invalid_config"})
        ctl = self.d / "ctl"
        ctl.write_text(
            f"#!{sys.executable}\n" + r"""
import json, os, sys
d = os.environ["TEST_DIR"]
cmd = sys.argv[1]
with open(os.path.join(d, "calls.jsonl"), "a") as f:
    f.write(json.dumps(cmd) + "\n")
if cmd == "usage":
    with open(os.path.join(d, "response.json")) as f:
        rc, body = json.load(f)
    print(json.dumps(body))
    sys.exit(rc)
elif cmd == "status":
    print(json.dumps({"ok": True, "r2_ok": True, "r2_epoch": 2, "r2_owner": "test-host"}))
elif cmd == "promote":
    print(json.dumps({"ok": True, "epoch": 3, "data_path": os.path.join(d, "remote")}))
else:
    print(json.dumps({"ok": True, "flushed": True}))
"""
        )
        ctl.chmod(0o755)
        self.env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.d),
            "TMPDIR": str(self.d),
            "TEST_DIR": str(self.d),
            "KEELSTATE_CTL": str(ctl),
            "KEELSTATE_MANIFEST": str(self.manifest),
            "KEELSTATE_LEDGER_GLOBS": str(self.d / "no-ledger-*.json"),
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "ZEROFS_PASSWORD": "test-password",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        self.ctl = ctl

    def put(self, base, rel, content):
        p = base / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content)

    def set_usage(self, rc, body):
        self.response.write_text(json.dumps([rc, body]))

    def pull(self, sources):
        stage = Path(tempfile.mkdtemp(dir=self.d, prefix="stage-"))
        self.manifest.write_text(json.dumps({
            "datasets": [{"dataset_id": "ds1", "sources": sources, "sqlite_dbs": []}]
        }))
        p = subprocess.run(
            ["bash", str(FAILOVER), "pull-back", "--config", str(self.config),
             "--dataset", "ds1", "--stage-root", str(stage)],
            env=self.env, cwd=self.d, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = json.loads(p.stdout)
        saved = json.loads((Path(out["stage_dir"]) / "pull-back-summary.json").read_text())
        self.assertEqual(saved, out)
        return out

    def watch(self, mode="once", *extra):
        cmd = ["--mode", mode, "--manifest", str(self.manifest), "--config", str(self.config),
               "--target-root", str(self.d / "mnt"), "--state-file", str(self.state),
               "--grailctl", str(self.ctl), "--no-priority-cadence"]
        if mode == "watch":
            argv = [sys.executable, "-c", WATCH_WRAPPER, str(WATCH)]
        else:
            argv = [sys.executable, str(WATCH)]
        p = subprocess.run(argv + cmd + list(extra), env=self.env, cwd=self.d,
                           capture_output=True, text=True, timeout=30)
        if mode == "watch":
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            return p, None
        try:
            out = json.loads(p.stdout)
        except ValueError:
            self.fail(p.stdout + p.stderr)
        return p, out

    def usage_calls(self):
        if not self.calls.exists():
            return 0
        return sum(1 for l in self.calls.read_text().splitlines() if json.loads(l) == "usage")


class PullBackTests(Fixture):
    def test_empty_dest_rel_compares_dataset_root(self):
        cur = self.data / "current"
        self.put(cur, "root.txt", "same")
        self.put(cur, "sub/nested.txt", "same nested")
        self.put(self.live, "root.txt", "same")
        self.put(self.live, "sub/nested.txt", "same nested")
        sources = [{"path": str(self.live), "dest_rel": ""}]
        out = self.pull(sources)
        self.assertEqual(out["added_on_standby_count"], 0, out)
        self.assertEqual(out["modified_on_standby_count"], 0, out)

        self.put(cur, "sub/nested.txt", "changed")
        self.put(cur, "new.txt", "new")
        out = self.pull(sources)
        self.assertEqual(out["added_sample"], ["new.txt"])
        self.assertEqual(out["modified_sample"], ["sub/nested.txt"])
        self.assertEqual((self.live / "sub/nested.txt").read_text(), "same nested")
        self.assertFalse((self.live / "new.txt").exists())

    def test_nonempty_and_default_destinations(self):
        cur = self.data / "current"
        self.put(cur, "named/a.txt", "a")
        self.put(self.live, "a.txt", "a")
        out = self.pull([{"path": str(self.live), "dest_rel": "named"}])
        self.assertEqual((out["added_on_standby_count"], out["modified_on_standby_count"]), (0, 0), out)

        shutil.rmtree(cur)
        self.put(cur, "live/a.txt", "b")
        out = self.pull([{"path": str(self.live)}])
        self.assertEqual(out["added_on_standby_count"], 0, out)
        self.assertEqual(out["modified_sample"], ["live/a.txt"])

    def test_root_sources_and_nested_mapping(self):
        cur = self.data / "current"
        self.put(cur, "a.txt", "a")
        self.put(cur, "b.txt", "b")
        self.put(cur, "nested/c.txt", "c")
        nested = self.d / "nested-live"
        self.put(self.live, "a.txt", "a")
        self.put(self.other, "b.txt", "b")
        self.put(nested, "c.txt", "c")
        out = self.pull([
            {"path": str(self.live), "dest_rel": ""},
            {"path": str(self.other), "dest_rel": ""},
            {"path": str(nested), "dest_rel": "nested"},
        ])
        self.assertEqual((out["added_on_standby_count"], out["modified_on_standby_count"]), (0, 0), out)


class BudgetReportingTests(Fixture):
    def test_usage_error_is_distinct_and_retried_by_next_once_run(self):
        p, out = self.watch()
        self.assertEqual(p.returncode, 7, p.stdout + p.stderr)
        self.assertEqual(out["error"], "usage_accounting_failed")
        self.assertEqual(out["budget_tier"], "usage_unknown")
        self.assertEqual(out["detail"], "usage_aggregate_failed_rc=2:invalid_config")
        self.assertEqual(self.usage_calls(), 1)

        p, out = self.watch()
        self.assertEqual(p.returncode, 7)
        self.assertEqual(out["error"], "usage_accounting_failed")
        self.assertEqual(self.usage_calls(), 2)

        self.set_usage(0, {"ok": True, "local": {"total": {"class_a": 1, "class_b": 1}}})
        p, out = self.watch()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue(out["ok"])
        self.assertEqual(self.usage_calls(), 3)
        self.assertNotIn("budget_usage_error", json.loads(self.state.read_text()))

        # Successful usage readings are still cached.
        p, out = self.watch()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.usage_calls(), 3)

    def test_other_budget_failures_keep_exit_code_and_distinct_reasons(self):
        self.set_usage(5, {"ok": False, "reason": "corrupt_usage_ledger"})
        p, out = self.watch()
        self.assertEqual(p.returncode, 7)
        self.assertEqual(out["error"], "corrupt_usage_ledger")
        self.assertIn("corrupt_usage_ledger", out["detail"])

        self.state.unlink()
        self.set_usage(0, {"ok": True, "local": {"total": {"class_a": 2000000, "class_b": 1}}})
        p, out = self.watch()
        self.assertEqual(p.returncode, 7, p.stdout + p.stderr)
        self.assertEqual(out["error"], "budget_abort_threshold_reached")

        p, out = self.watch("once", "--hard-storage-bytes", "0")
        self.assertEqual(p.returncode, 7, p.stdout + p.stderr)
        self.assertEqual(out["error"], "paused_storage_hard_limit")

    def test_continuous_watch_keeps_retry_backoff(self):
        self.watch("watch")
        # Initial attempt, no retry on the next cycle, retry after 300 seconds.
        self.assertEqual(self.usage_calls(), 2)


if __name__ == "__main__":
    unittest.main()
