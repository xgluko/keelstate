"""Budget reconcile must not understate local usage from corrupt ledgers or accept negative totals."""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "fleet" / "keelstate-budget-reconcile.py"


class BudgetReconcile(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-budget-"))
        (self.tmp / "ds1").mkdir()
        (self.tmp / "ds2").mkdir()
        m = time.strftime("%Y-%m", time.gmtime())
        (self.tmp / "ds1" / "r2_usage.json").write_text(json.dumps({"months": {m: {"total": {"class_a": 100, "class_b": 50}}}}))
        self.good2 = json.dumps({"months": {m: {"total": {"class_a": 900, "class_b": 5}}}})
        (self.tmp / "ds2" / "r2_usage.json").write_text(self.good2)

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_rec(self, *extra):
        e = {k: v for k, v in os.environ.items() if k != "GRAIL_BUNDLE"}
        e.update({"KEELSTATE_STATE_DIR": str(self.tmp), "KEELSTATE_LEDGER_GLOBS": str(self.tmp / "*" / "r2_usage.json")})
        out = self.tmp / "out.json"
        r = subprocess.run([sys.executable, str(SCRIPT), "--out", str(out), "--manifest", str(self.tmp / "none.json"), *extra],
                           env=e, capture_output=True, text=True, timeout=30)
        return r, out

    def test_valid_ledgers_summed(self):
        r, out = self.run_rec("--cf-class-a", "1200", "--cf-class-b", "60")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(json.loads(out.read_text())["local_ledgers_class_a_at_reconcile"], 1000)

    def test_corrupt_ledger_fails_closed(self):
        (self.tmp / "ds2" / "r2_usage.json").write_text('{"months": {broken')
        r, out = self.run_rec("--cf-class-a", "1200", "--cf-class-b", "60")
        self.assertEqual(r.returncode, 2, r.stdout)
        self.assertEqual(json.loads(r.stdout)["error"], "local_ledger_unreadable")
        self.assertFalse(out.exists())

    def test_negative_totals_rejected(self):
        r, out = self.run_rec("--cf-class-a", "-5", "--cf-class-b", "60")
        self.assertEqual(r.returncode, 2)
        self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
