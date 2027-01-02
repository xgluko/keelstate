"""Offline onboarding tests. All controller, watcher and daemon calls are fakes."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid


def load(name):
    path = Path(__file__).resolve().parents[1] / "fleet" / f"keelstate-{name}-sync.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


roster = load("roster")
watch = load("watch")
EMPTY = dict(reason="not_initialized", r2_ok=True, r2_owner=None, r2_epoch=None)
LOCAL = dict(r2_ok=True, r2_owner="primary", r2_epoch=1, local_epoch=1, mounted=True)


def read(path):
    return json.loads(path.read_text())


class Onboarding(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.bot = str(uuid.uuid4())
        self.agents = self.root / "agents"
        (self.agents / self.bot).mkdir(parents=True)
        self.mf = self.root / "manifest.json"
        self.mf.write_text('{"datasets":[]}')
        self.cfg = self.root / "config.json"
        self.cfg.write_text(json.dumps(dict(host_id="primary", mount_root=str(self.root),
                                            datasets={"existing": {"custom": True}})))
        self.cfg.chmod(0o640)
        self.state = self.root / "state"
        self.argv = ["roster", "--manifest", str(self.mf), "--agents-dir", str(self.agents),
                     "--state-file", str(self.state), "--ctl", "ctl", "--config", str(self.cfg)]
        self.events = []
        self.running = True
        self.status = (10, EMPTY)
        self.enterContext(patch.object(subprocess, "run", side_effect=self.fake))
        self.proc = self.enterContext(patch.object(subprocess, "Popen"))
        self.wait = self.proc.return_value.__enter__.return_value.wait
        self.wait.return_value = 0

    def fake(self, cmd, **kwargs):
        tool, action = cmd[:2]
        self.events.append((tool, action))
        rc, data = 0, {}
        if tool == "daemon":
            if action == "status":
                rc = int(not self.running)
            else:
                self.assertIn(action, ("stop", "restart"))
                self.running = action == "restart"
        else:
            self.assertEqual(tool, "ctl")
            ds = cmd[cmd.index("--dataset") + 1]
            rows = read(self.cfg)["datasets"]
            row = next(r for r in rows if r["id"] == ds) if isinstance(rows, list) else rows[ds]
            self.assertTrue(row["pitr_enabled"])
            if action == "status":
                rc, data = self.status
            elif action == "unmount":
                data = {"ok": True}
            else:
                self.assertEqual(action, "promote")
                self.assertEqual(cmd[cmd.index("--expect-epoch"): -1],
                                 ["--expect-epoch", "0", "--profile", "mirror", "--reuse-if-owner"])
                self.status = (0, LOCAL)
                data = {"ok": True}
        return subprocess.CompletedProcess(cmd, rc, json.dumps(data), "untrusted stderr")

    def call(self, *flags, rc=0):
        out = io.StringIO()
        with patch.object(sys, "argv", self.argv + list(flags)), contextlib.redirect_stdout(out):
            self.assertEqual(roster.main(), rc, out.getvalue())
        self.assertNotIn("untrusted stderr", out.getvalue())
        result = json.loads(out.getvalue())
        self.assertEqual(result["ok"], rc == 0)
        return result

    def test_plan_and_apply(self):
        before = self.cfg.read_bytes()
        plan = self.call("--seed-new")["planned"]
        self.assertIn("stage_manifest", plan)
        self.assertFalse(self.events)
        self.assertEqual(self.cfg.read_bytes(), before)
        self.assertFalse((self.root / "backups").exists())
        self.argv += ["--daemon-ctl", "daemon"]
        self.call("--apply")
        self.assertEqual(self.events, [("daemon", "status"), ("daemon", "stop"), ("daemon", "status"),
                                       ("ctl", "status"), ("ctl", "promote"), ("ctl", "status"),
                                       ("ctl", "unmount"), ("daemon", "restart")])
        ds = read(self.mf)["datasets"][0]["dataset_id"]
        self.assertEqual(read(self.cfg)["datasets"], {"existing": {"custom": True}, ds: dict(
            id=ds, pitr_enabled=True, pitr_tier="hot", pitr_interval_secs=900,
            pitr_source_dir=str(self.root / ds / "data"))})
        self.assertEqual(self.cfg.stat().st_mode & 0o777, 0o640)
        self.assertEqual(next(self.root.glob("backups/config.*")).read_bytes(), before)
        self.proc.assert_not_called()
        self.assertFalse(self.call("--apply")["changed"])
        self.call("--apply", "--seed-new")
        self.assertIn("--live-manifest", self.proc.call_args.args[0])
        self.assertEqual(self.events.count(("ctl", "promote")), 1)

    def test_conflict_and_custom_manifest_isolation(self):
        ds = self.call()["to_onboard"][0]["dataset_id"]
        self.cfg.write_text(json.dumps({"datasets": {ds: {"pitr_enabled": False}}}))
        self.call("--apply", rc=1)
        self.argv = self.argv[:-2]
        self.call("--apply", rc=1)
        self.assertFalse(self.events)
        self.assertEqual(read(self.mf)["datasets"], [])

    def test_fail_closed(self):
        for self.status in [(10, dict(EMPTY, r2_owner="other")), (10, dict(EMPTY, r2_ok=False)),
                            (0, dict(LOCAL, fenced=True)), (0, dict(LOCAL, local_epoch=2)),
                            (0, dict(LOCAL, mounted=False)), (0, dict(LOCAL, r2_owner="other"))]:
            self.call("--apply", rc=1)
            self.assertEqual(read(self.mf)["datasets"], [])
        self.assertNotIn(("ctl", "promote"), self.events)

    def test_seed_failure_resumes_without_promoting_again(self):
        self.argv += ["--daemon-ctl", "daemon"]
        def failed_seed(timeout):
            cmd = self.proc.call_args.args[0]
            self.assertIn("--require-mounted", cmd)
            self.assertFalse(self.running)
            self.assertEqual(read(self.mf)["datasets"], [])
            self.assertEqual(read(Path(cmd[cmd.index("--manifest") + 1]))["datasets"][0]["bot_id"], self.bot)
            return 1
        self.wait.side_effect = failed_seed
        self.call("--apply", "--seed-new", rc=1)
        self.assertTrue(self.running)
        self.assertFalse(list(self.root.glob(".manifest.json.*")))
        self.status = (10, EMPTY)
        self.call("--apply", rc=1)
        self.assertEqual(read(self.mf)["datasets"], [])
        self.status = (0, LOCAL)
        self.wait.side_effect = None
        self.call("--apply")
        self.assertEqual(self.events.count(("ctl", "promote")), 1)
        self.assertEqual(self.wait.call_count, 2)
        self.assertEqual(len(read(self.mf)["datasets"]), 1)
        self.assertFalse(list(self.root.glob("*.pending.json")))

    def test_timeout_keeps_manifest_and_stopped_daemon(self):
        self.running = False
        self.wait.side_effect = subprocess.TimeoutExpired("watch", 600)
        with patch.object(os, "killpg") as kill:
            self.call("--apply", "--daemon-ctl", "daemon", "--seed-new", rc=1)
            kill.assert_called_once()
        self.assertFalse(self.running)
        self.assertEqual(read(self.mf)["datasets"], [])

    def test_standby_copy_after_publication(self):
        def copy(path, scp, ssh, host, remote):
            self.assertEqual(read(path)["datasets"][0]["bot_id"], self.bot)
            self.assertEqual((host, remote), ("standby", "/manifest.json"))
            return {"ok": False, "stage": "timeout"}

        with patch.object(roster, "atomic_scp", side_effect=copy):
            result = self.call("--apply", "--sync-standbys", "--standby", "standby:/manifest.json", rc=1)
        self.assertFalse(result["standby_sync"][0]["ok"])
        self.assertEqual(self.events.count(("ctl", "promote")), 1)

    def test_retirement_guard_precedes_onboarding(self):
        self.mf.write_text(json.dumps({"datasets": [{"dataset_id": "old", "bot_id": str(uuid.uuid4())}]}))
        self.call("--apply", "--max-retire-count", "0", rc=3)
        self.assertFalse(self.events)
        self.assertFalse(list(self.root.glob("*.pending.json")))

    def test_work(self):
        work = self.root / "work"
        work.mkdir()
        (work / "file").write_text("abc")
        (work / "skip.lock").write_text("ignored")
        self.argv += ["--workspace-root", str(self.root)]
        def add(path, rc=0):
            return self.call("--apply", "--work-dir", f"{self.bot}={path}", rc=rc)
        add(self.root.parent, 1)
        (self.root / "link").symlink_to(self.root.parent)
        add(self.root / "link", 1)
        self.mf.write_text(json.dumps({"datasets": [], "global_exclusions": ["work/sub"]}))
        add(work, 1)
        self.assertFalse(self.events)
        self.mf.write_text('{"datasets":[]}')
        add(work)
        self.assertFalse(add(work)["changed"])
        entry = read(self.mf)["datasets"][0]
        self.assertEqual(entry["sources"][0]["dest_rel"], "work/work")
        self.assertEqual((entry["working_data_bytes"], entry["total_files"]), (3, 1))

    def test_once(self):
        ds = {"dataset_id": "sample"}
        self.mf.write_text(json.dumps({"datasets": [ds]}))
        self.cfg.write_text(json.dumps({"backend": "zfs", "host_id": "primary", "mount_root": str(self.root)}))
        self.enterContext(patch.object(watch, "load_bundle_once", return_value={}))
        self.enterContext(patch.object(watch, "acquire_singleton", return_value=1))
        self.enterContext(patch.object(watch, "run_json_cmd", return_value=(0, dict(LOCAL, mounted=False))))
        journal = Path(str(self.mf) + ".pending.json")
        journal.write_text(json.dumps({"entries": [{"dataset_id": "pending"}]}))
        unchanged = dict(last_sync_ts=1, last_fp=watch.dataset_fingerprint(ds))
        for state, flags, action, rc in [
            ({}, ["--max-hot-mounts", "1"], "deferred_hot_mount_full", 1),
            (dict(next_retry_ts=time.time() + 100), [], "backoff", 1),
            (unchanged, [], "unchanged_precheck_skip", 0),
            (unchanged, ["--require-mounted"], "local_mount_required", 1),
            ({}, ["--require-mounted"], "local_mount_required", 1),
        ]:
            self.state.write_text(json.dumps({"datasets": {"sample": state, "pending": {"mounted": True}}}))
            out = io.StringIO()
            argv = ["watch", "--mode", "once", "--manifest", str(self.mf), "--config", str(self.cfg),
                    "--state-file", str(self.state), *flags]
            with patch.object(sys, "argv", argv), contextlib.redirect_stdout(out):
                self.assertEqual(watch.main(), rc, out.getvalue())
            result = json.loads(out.getvalue())
            self.assertEqual((result["ok"], result["results"][0]["action"]), (rc == 0, action))

    def test_retry_rescans_sources_that_appeared_later(self):
        self.wait.side_effect = lambda timeout: 1
        self.call("--apply", "--seed-new", rc=1)
        self.wait.side_effect = None
        self.status = (0, LOCAL)
        (self.agents / self.bot / "profile.json").write_text('{"name": "late"}')
        self.call("--apply")
        entry = read(self.mf)["datasets"][0]
        self.assertIn("agent-data/profile.json", [s["dest_rel"] for s in entry["sources"]])
        self.assertEqual(self.events.count(("ctl", "promote")), 1)

    def test_batch_releases_each_new_mount(self):
        for _ in range(11):
            (self.agents / str(uuid.uuid4())).mkdir()
        self.call("--apply", "--seed-new")
        self.assertEqual(len(read(self.mf)["datasets"]), 12)
        self.assertEqual(self.events.count(("ctl", "unmount")), 12)
        self.assertEqual(self.wait.call_count, 12)

    def test_list_form_datasets_config(self):
        self.cfg.write_text(json.dumps({"host_id": "primary", "mount_root": str(self.root),
                                        "datasets": [{"id": "existing", "backend": "zfs"}]}))
        self.call("--apply")
        rows = read(self.cfg)["datasets"]
        self.assertIsInstance(rows, list)
        self.assertEqual(rows[0], {"id": "existing", "backend": "zfs"})
        self.assertEqual(len(rows), 2)
        self.assertTrue(rows[1]["pitr_enabled"])

    def test_zfs_status_onboarding(self):
        self.status = (0, {"ok": True, "backend": "zfs", "exists": False, "owner_record": None})
        orig = self.fake
        def fake(cmd, **kw):
            res = orig(cmd, **kw)
            if cmd[1] == "promote":
                self.status = (0, {"ok": True, "backend": "zfs", "exists": True, "mounted": True,
                                   "owner_record": {"owner": "primary", "epoch": 1},
                                   "zfs_properties": {"org.keelstate:epoch": "1"}})
            return res
        with patch.object(subprocess, "run", side_effect=fake):
            self.call("--apply")
        self.assertEqual(len(read(self.mf)["datasets"]), 1)
        self.assertIn(("ctl", "promote"), self.events)


    @contextlib.contextmanager
    def epoch_controller(self):
        """Controller fake whose unmount releases the mount and whose promote is an epoch CAS."""
        self.authority = {"owner": None, "epoch": 0, "mounted": False}
        self.promotes = []
        self.before_promote = None
        orig = self.fake

        def fake(cmd, **kw):
            if cmd[0] != "ctl":
                return orig(cmd, **kw)
            action = cmd[1]
            self.events.append(("ctl", action))
            a = self.authority
            rc, data = 0, {"ok": True}
            if action == "status":
                if a["owner"] is None:
                    rc, data = 10, dict(EMPTY)
                else:
                    data = dict(r2_ok=True, r2_owner=a["owner"], r2_epoch=a["epoch"], local_epoch=a["epoch"],
                                mounted=a["mounted"], mount_state="mounted" if a["mounted"] else "unmounted")
            elif action == "unmount":
                a["mounted"] = False
            elif action == "promote":
                expected = int(cmd[cmd.index("--expect-epoch") + 1]) if "--expect-epoch" in cmd else None
                self.promotes.append(expected)
                if self.before_promote is not None:
                    hook, self.before_promote = self.before_promote, None
                    hook()
                if expected is not None and expected != a["epoch"]:
                    rc, data = 4, {"ok": False, "reason": "epoch_promote_failed"}
                else:
                    a.update(owner="primary", epoch=a["epoch"] + 1, mounted=True)
                    data = {"ok": True, "epoch": a["epoch"]}
            else:
                self.fail(f"unexpected action {action}")
            return subprocess.CompletedProcess(cmd, rc, json.dumps(data), "untrusted stderr")

        with patch.object(subprocess, "run", side_effect=fake):
            yield

    def takeover(self):
        self.authority.update(owner="other", epoch=self.authority["epoch"] + 1, mounted=False)

    def test_retry_remounts_with_recorded_epoch(self):
        with self.epoch_controller():
            self.wait.return_value = 1
            self.call("--apply", "--seed-new", rc=1)
            path = Path(str(self.mf) + ".pending.json")
            ds = read(path)["initialized"][0]
            self.assertEqual(read(path)["fences"][ds], {"owner": "primary", "epoch": 1})
            for previous in (1, 2):
                self.authority["mounted"] = False
                self.call("--apply", rc=1)
                self.assertEqual(self.promotes[-1], previous)
                self.assertEqual(read(path)["fences"][ds], {"owner": "primary", "epoch": previous + 1})
            self.authority["mounted"] = False
            self.wait.return_value = 0
            self.call("--apply")
            self.assertEqual(self.promotes, [0, 1, 2, 3])
            self.assertEqual(self.authority, {"owner": "primary", "epoch": 4, "mounted": False})
            self.assertEqual(len(read(self.mf)["datasets"]), 1)
            self.assertFalse(path.exists())

    def assert_retry_refused(self, mutate, expected_promotes):
        with self.epoch_controller():
            self.wait.return_value = 1
            self.call("--apply", "--seed-new", rc=1)
            self.wait.return_value = 0
            self.authority["mounted"] = False
            journal = Path(str(self.mf) + ".pending.json")
            mutate(journal)
            self.call("--apply", rc=1)
            self.assertEqual(self.promotes, expected_promotes)
            self.assertEqual(read(self.mf)["datasets"], [])
            self.assertTrue(journal.exists())

    def test_retry_refuses_dataset_taken_over_before_retry(self):
        self.assert_retry_refused(lambda j: self.takeover(), [0])
        self.assertEqual(self.authority, {"owner": "other", "epoch": 2, "mounted": False})

    def test_retry_refuses_takeover_between_status_and_remount(self):
        self.assert_retry_refused(lambda j: setattr(self, "before_promote", self.takeover), [0, 1])
        self.assertEqual(self.authority, {"owner": "other", "epoch": 2, "mounted": False})

    def test_retry_refuses_changed_epoch_of_same_owner(self):
        def bump(_):
            self.authority["epoch"] += 1
        self.assert_retry_refused(bump, [0])
        self.assertEqual(self.authority["epoch"], 2)

    def test_retry_refuses_changed_epoch_even_when_mounted(self):
        def change(_):
            self.authority.update(epoch=3, mounted=True)
        self.assert_retry_refused(change, [0])

    def test_retry_refuses_journal_without_recorded_epoch(self):
        def drop(j):
            data = read(j)
            data.pop("fences")
            j.write_text(json.dumps(data))
        self.assert_retry_refused(drop, [0])

    def test_retry_refuses_changed_local_host(self):
        self.assert_retry_refused(lambda j: os.environ.__setitem__("GRAIL_HOST_ID", "other"), [0])

    def test_retry_recovers_remount_interrupted_before_journal_update(self):
        with self.epoch_controller():
            self.wait.return_value = 1
            self.call("--apply", "--seed-new", rc=1)
            self.wait.return_value = 0
            self.authority["mounted"] = False
            journal = Path(str(self.mf) + ".pending.json")
            original = roster.save

            def crash(path, obj, backups=None):
                if path == journal and any(f.get("epoch") == 2 for f in obj.get("fences", {}).values()):
                    raise RuntimeError("crash before saving remount")
                return original(path, obj, backups)
            with patch.object(roster, "save", side_effect=crash):
                self.call("--apply", rc=1)
            ds = read(journal)["initialized"][0]
            self.assertEqual(read(journal)["fences"][ds], {"owner": "primary", "epoch": 1, "remounting": True})
            self.call("--apply")
            self.assertEqual(self.promotes, [0, 1])
            self.assertEqual(len(read(self.mf)["datasets"]), 1)

    def test_zfs_retry_remounts_with_recorded_epoch_and_refuses_takeover(self):
        zfs = {"exists": False, "owner": None, "epoch": 0, "mounted": False}
        promotes = []
        takeover = [False]

        def fake(cmd, **kw):
            self.assertEqual(cmd[0], "ctl")
            action = cmd[1]
            rc, data = 0, {"ok": True}
            if action == "status":
                data = {"ok": True, "backend": "zfs", "exists": zfs["exists"]}
                data["owner_record"] = ({"owner": zfs["owner"], "epoch": zfs["epoch"]} if zfs["owner"] else None)
                if zfs["exists"]:
                    data.update(mounted=zfs["mounted"], zfs_properties={"org.keelstate:epoch": str(zfs["epoch"])})
            elif action == "unmount":
                zfs["mounted"] = False
            elif action == "promote":
                expected = int(cmd[cmd.index("--expect-epoch") + 1])
                promotes.append(expected)
                if takeover[0] and expected:
                    zfs.update(owner="other", epoch=zfs["epoch"] + 1, mounted=False)
                if expected != zfs["epoch"]:
                    rc, data = 4, {"ok": False}
                else:
                    zfs.update(exists=True, owner="primary", epoch=zfs["epoch"] + 1, mounted=True)
                    data = {"ok": True, "epoch": zfs["epoch"]}
            return subprocess.CompletedProcess(cmd, rc, json.dumps(data), "untrusted stderr")

        with patch.object(subprocess, "run", side_effect=fake):
            self.wait.return_value = 1
            self.call("--apply", "--seed-new", rc=1)
            zfs["mounted"] = False
            self.call("--apply", rc=1)  # remount succeeds, seed fails again
            self.assertEqual(promotes, [0, 1])
            path = Path(str(self.mf) + ".pending.json")
            ds = read(path)["initialized"][0]
            self.assertEqual(read(path)["fences"][ds], {"owner": "primary", "epoch": 2})
            zfs["mounted"] = False
            takeover[0] = True
            self.wait.return_value = 0
            self.call("--apply", rc=1)
            self.assertEqual(promotes, [0, 1, 2])
            self.assertEqual((zfs["owner"], zfs["epoch"]), ("other", 3))
            self.assertEqual(read(self.mf)["datasets"], [])

if __name__ == "__main__":
    unittest.main()
