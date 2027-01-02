#!/usr/bin/env python3
"""Fleet operational fixes, using only temporary directories and a fake CLI."""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

FLEET = Path(__file__).resolve().parents[1] / "fleet"

FAKE_CTL = r'''#!/usr/bin/env python3
import json, os, sys
mode = os.environ.get("FAKE_MODE", "s3")
d = os.environ["FAKE_DIR"]
args = sys.argv[1:]
cmd = args[0]
def opt(n, default=None):
    return args[args.index(n)+1] if n in args else default
ds = opt("--dataset")
with open(os.path.join(d, "calls.log"), "a") as log:
    log.write(" ".join(args) + "\n")
sp = os.path.join(d, "epoch.json")
st = json.load(open(sp)) if os.path.exists(sp) else {"epoch": 3, "owner": "primary"}
mnt = os.environ["FAKE_MNT"]
if cmd == "preflight":
    if mode == "s3":
        print(json.dumps({"ok": True, "r2_ok": True, "r2_epoch": st["epoch"], "r2_owner": st["owner"]}))
    else:
        print(json.dumps({"ok": True, "backend": "zfs", "pool": "tank", "dataset_exists": True}))
    sys.exit(0)
if cmd == "status":
    if mode == "s3":
        print(json.dumps({"ok": True, "dataset": ds, "r2_ok": True, "r2_epoch": st["epoch"], "r2_owner": st["owner"], "mounted": False}))
    else:
        rec = None if st["owner"] is None else {"epoch": st["epoch"], "owner": st["owner"]}
        print(json.dumps({"ok": True, "backend": "zfs", "dataset": ds, "exists": True, "mounted": False,
                          "owner_record": rec, "zfs_properties": {}}))
    sys.exit(0)
if cmd == "promote":
    exp = opt("--expect-epoch")
    if exp is not None and int(exp) != st["epoch"]:
        print(json.dumps({"ok": False, "reason": "epoch_mismatch"})); sys.exit(4)
    st["epoch"] += 1
    json.dump(st, open(sp, "w"))
    if mode == "s3":
        print(json.dumps({"ok": True, "dataset": ds, "epoch": st["epoch"], "data_path": os.path.join(mnt, ds, "data")}))
    else:
        print(json.dumps({"ok": True, "backend": "zfs", "dataset": ds, "epoch": st["epoch"], "mountpoint": os.path.join(mnt, ds)}))
    sys.exit(0)
if cmd in ("flush", "unmount"):
    print(json.dumps({"ok": True, "dataset": ds, "unmounted": True, "flushed": True, "epoch": st["epoch"]})); sys.exit(0)
sys.exit(2)
'''

class Sandbox(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-failover-audit-"))
        t = self.tmp
        (t / "bin").mkdir()
        (t / "state").mkdir()
        self.ctl = t / "bin" / "fake-ctl"
        self.ctl.write_text(FAKE_CTL)
        self.ctl.chmod(0o755)
        data = t / "mnt" / "agent-a" / "data"
        (data / "current" / "ws").mkdir(parents=True)
        (data / "current" / "ws" / "a.txt").write_text("hi\n")
        (data / ".grail-current.json").write_text(json.dumps({"dataset_id": "agent-a", "generation_id": "g1"}))
        sha = hashlib.sha256(b"hi\n").hexdigest()
        (data / ".grail-receipt.json").write_text(json.dumps({"dataset_id": "agent-a", "generation_id": "g1",
            "files": [{"rel_path": "ws/a.txt", "size_bytes": 3, "sha256": sha}], "sqlite_dbs": []}))
        (t / "live" / "ws").mkdir(parents=True)
        (t / "live" / "ws" / "a.txt").write_text("hi\n")
        for host in ("standby", "primary"):
            (t / f"{host}-config.json").write_text(json.dumps({"host_id": host, "mount_root": str(t / "mnt")}))
        (t / "manifest.json").write_text(json.dumps({"datasets": [{"dataset_id": "agent-a",
            "sources": [{"path": str(t / "live" / "ws"), "dest_rel": "ws"}]}]}))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def env(self, mode="s3", **extra):
        t = self.tmp
        e = {k: v for k, v in os.environ.items() if not k.startswith(('KEELSTATE_', 'GRAIL_'))}
        e.update({"FAKE_MODE": mode, "FAKE_DIR": str(t / "state"), "FAKE_MNT": str(t / "mnt"),
                  "KEELSTATE_CTL": str(self.ctl), "KEELSTATE_STATE_DIR": str(t / "state"),
                  "KEELSTATE_MANIFEST": str(t / "manifest.json"), "KEELSTATE_CONFIG": str(t / "standby-config.json"),
                  })
        e.update(extra)
        return e

    def set_epoch(self, epoch, owner="primary"):
        (self.tmp / "state" / "epoch.json").write_text(json.dumps({"epoch": epoch, "owner": owner}))
        (self.tmp / "state" / "calls.log").unlink(missing_ok=True)

    def calls(self):
        p = self.tmp / "state" / "calls.log"
        return p.read_text() if p.exists() else ""

    def run_script(self, name, *args, env=None):
        return subprocess.run(["bash", str(FLEET / name), *args], env=env or self.env(),
                              capture_output=True, text=True, timeout=60)


class FleetOperations(Sandbox):
    def pull(self, *extra):
        return self.run_script("keelstate-failover.sh", "pull-back", "--config",
                               str(self.tmp / "primary-config.json"), "--dataset", "agent-a", *extra)

    def unmounts(self):
        return [line for line in self.calls().splitlines() if line.startswith("unmount ")]

    def stages(self):
        root = self.tmp / "state" / "standby-imports" / "agent-a"
        return sorted(root.iterdir()) if root.exists() else []

    def remove_current(self):
        data = self.tmp / "mnt" / "agent-a" / "data"
        (data / "current").rename(data / "current.bak")

    def test_successful_pull_back_unmounts_once(self):
        self.set_epoch(3, "standby")
        r = self.pull()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(len(self.unmounts()), 1)
        summary = json.loads((self.stages()[0] / "pull-back-summary.json").read_text())
        self.assertTrue(summary["ok"])

    def test_failed_staging_unmounts_and_marks_stage_incomplete(self):
        self.remove_current()
        self.set_epoch(3, "standby")
        r = self.pull()
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(len(self.unmounts()), 1)
        self.assertNotIn("--force", self.unmounts()[0])
        summary = json.loads((self.stages()[0] / "pull-back-summary.json").read_text())
        self.assertIs(summary["ok"], False)
        self.assertIs(summary["incomplete"], True)

    def test_failed_staging_honors_keep_mounted(self):
        self.remove_current()
        self.set_epoch(3, "standby")
        r = self.pull("--keep-mounted")
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(self.unmounts(), [])
        summary = json.loads((self.stages()[0] / "pull-back-summary.json").read_text())
        self.assertTrue(summary["incomplete"])

    def test_refused_promote_does_not_unmount(self):
        self.set_epoch(3, "standby")
        ctl = self.ctl.read_text()
        self.ctl.write_text(ctl.replace('if cmd == "promote":',
            'if cmd == "promote":\n    print(json.dumps({"ok": False})); sys.exit(4)'))
        r = self.pull()
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)
        self.assertEqual(self.unmounts(), [])
        self.assertEqual(self.stages(), [])

    def test_failure_preserves_preexisting_stage_summary(self):
        self.remove_current()
        stage = self.tmp / "stages" / "agent-a" / "fixed"
        stage.mkdir(parents=True)
        old = '{"ok": true, "note": "previous stage"}'
        (stage / "pull-back-summary.json").write_text(old)
        date = self.tmp / "bin" / "date"
        date.write_text("#!/usr/bin/env bash\necho fixed\n")
        date.chmod(0o755)
        self.set_epoch(3, "standby")
        e = self.env()
        e["PATH"] = str(self.tmp / "bin") + os.pathsep + e.get("PATH", "")
        r = self.run_script("keelstate-failover.sh", "pull-back", "--config",
                            str(self.tmp / "primary-config.json"), "--dataset", "agent-a",
                            "--stage-root", str(self.tmp / "stages"), env=e)
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual((stage / "pull-back-summary.json").read_text(), old)
        self.assertEqual(len(self.unmounts()), 1)

    def health(self, state):
        p = self.tmp / "ws.json"
        p.write_text(json.dumps(state))
        d = self.tmp / "daemon-ok"
        d.write_text("#!/usr/bin/env bash\nexit 0\n")
        d.chmod(0o755)
        e = self.env(GRAIL_STATE_FILE=str(p), GRAIL_DAEMON_SH=str(d),
                     GRAIL_MANIFEST_FILE=str(self.tmp / "manifest.json"))
        r = self.run_script("keelstate-healthcheck.sh", env=e)
        return r, json.loads(r.stdout)

    def test_malformed_dataset_entries_emit_json_alerts(self):
        for entry, tag in ((None, "dataset_entry"), ({"first_dirty_ts": "x"}, "first_dirty_ts"),
                           ({"failures": "many"}, "failures")):
            with self.subTest(tag=tag):
                r, out = self.health({"heartbeat_ts": time.time(), "datasets": {"a": entry}})
                self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
                self.assertIn(f"state_malformed:{tag}:a", out["alerts"])
        r, out = self.health({"heartbeat_ts": time.time(), "datasets": {"a": {"failures": 0}}})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_merge_back_refuses_receipt_without_base_hash(self):
        self.set_epoch(3, "standby")
        r = self.pull()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        stage = self.stages()[0]
        receipt = stage / ".grail-receipt.json"
        data = json.loads(receipt.read_text())

        cmd = [sys.executable, str(FLEET / "keelstate-merge-back.py"), "--stage-dir", str(stage),
               "--manifest", str(self.tmp / "manifest.json"), "--dataset", "agent-a"]
        for section, prefix in (("files", "receipt_entry_missing_sha256"),
                                ("sqlite_dbs", "receipt_db_entry_missing_sha256")):
            with self.subTest(section=section):
                changed = json.loads(json.dumps(data))
                if section == "files":
                    del changed["files"][0]["sha256"]
                else:
                    changed["sqlite_dbs"] = [{"rel_path": "ws/db.sqlite"}]
                receipt.write_text(json.dumps(changed))
                r = subprocess.run(cmd, env=self.env(), capture_output=True, text=True, timeout=30)
                self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
                self.assertIn(prefix, r.stdout)

    def test_fleet_env_expands_leading_home(self):
        home = str(self.tmp / "home with space")
        imports = str(self.tmp / "imports") + "\n"
        e = self.env(HOME=home, KEELSTATE_CONFIG_DIR="~/cfg", KEELSTATE_STATE_DIR="~",
                     KEELSTATE_CONFIG="literal~/config", KEELSTATE_MANIFEST=str(self.tmp / "m"),
                     KEELSTATE_IMPORT_DIR=imports)
        code = "import json, os; print(json.dumps({k: v for k, v in os.environ.items() if k.startswith('KEELSTATE_')}))"
        r = subprocess.run(["bash", "-c", 'set -a; source "$1"; exec "$2" -c "$3"', "bash",
                            str(FLEET / "keelstate-fleet-env.sh"), sys.executable, code],
                           env=e, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = json.loads(r.stdout)
        self.assertEqual(out["KEELSTATE_CONFIG_DIR"], home + "/cfg")
        self.assertEqual(out["KEELSTATE_STATE_DIR"], home)
        self.assertEqual(out["KEELSTATE_CONFIG"], "literal~/config")
        self.assertEqual(out["KEELSTATE_MANIFEST"], str(self.tmp / "m"))
        self.assertEqual(out["KEELSTATE_IMPORT_DIR"], imports)

    def test_final_unmount_failure_preserves_completed_summary(self):
        self.set_epoch(3, "standby")
        ctl = self.ctl.read_text()
        replacement = 'if cmd == "unmount":\n    print(json.dumps({"ok": False})); sys.exit(6)\nif cmd in ("flush", "unmount"):'
        self.ctl.write_text(ctl.replace('if cmd in ("flush", "unmount"):', replacement))
        r = self.pull()
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertEqual(len(self.unmounts()), 1)
        summary = json.loads((self.stages()[0] / "pull-back-summary.json").read_text())
        self.assertTrue(summary["ok"])


if __name__ == "__main__":
    unittest.main()
