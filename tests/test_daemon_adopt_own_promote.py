#!/usr/bin/env python3
"""Daemon adopts an epoch only when durable local evidence proves this node's own promote committed it."""
import importlib.machinery
import importlib.util
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pitr_controller_port import ControllerFixture, ctl  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
_loader = importlib.machinery.SourceFileLoader("ks_daemon", str(ROOT / "fleet" / "keelstate-watch-sync.py"))
daemon = importlib.util.module_from_spec(importlib.util.spec_from_loader("ks_daemon", _loader))
_loader.exec_module(daemon)
TIMEOUT = ctl.s3_epoch.S3RemoteTimeoutError


class AdoptOwnPromote(ControllerFixture):
    def setUp(self):
        super().setUp()
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True}), 0)
        self.patch(ctl.s3_epoch.time, "sleep")
        self.cfg_path = Path(self.root) / "config.json"
        self.cfg_path.write_text(json.dumps({k: v for k, v in self.cfg.items() if not k.startswith("_")}))
        self.known = self.store.get_owner("vol")[0]["epoch"]
        st = json.loads(self.path.read_text())
        st["status"] = "unmounted"
        st["desired_mounted"] = False
        self.path.write_text(json.dumps(st))

    def ambiguous_promote(self, kill=False):
        """Promote commits owner.json, then every read-back fails (or the process is killed)."""
        orig = self.objects.request
        flag = {"put": False}

        def req(method, key, body=b"", extra_headers=None):
            if method == "PUT" and key == self.owner_key:
                orig(method, key, body, extra_headers)
                flag["put"] = True
                if kill:
                    raise KeyboardInterrupt("killed after commit")
                raise TIMEOUT("S3 network/timeout error on PUT owner: timed out")
            if method == "GET" and key == self.owner_key and flag["put"]:
                raise TIMEOUT("S3 network/timeout error on GET owner: timed out")
            return orig(method, key, body, extra_headers)

        self.objects.request = req
        try:
            if kill:
                with self.assertRaises(KeyboardInterrupt):
                    ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True})
            else:
                with self.assertRaises(ctl.GrailError) as c:
                    ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True})
                self.assertEqual(c.exception.reason, "epoch_promote_failed")
        finally:
            self.objects.request = orig

    def status(self):
        rec = self.store.get_owner("vol")[0]
        local = json.loads(self.path.read_text())
        lag = int(rec["epoch"]) > int(local.get("epoch") or 0)
        recorded = local.get("status") == "fenced" or bool(getattr(self, "log_fenced", False))
        foreign = rec.get("owner") != "a"
        return {"r2_ok": True, "r2_owner": rec.get("owner"), "r2_epoch": rec.get("epoch"),
                "r2_promote_id": rec.get("promote_id"), "local_epoch": local.get("epoch"),
                "mounted": False, "fenced": foreign or lag or recorded,
                "fenced_epoch_lag_only": lag and not recorded and not foreign}

    def guard(self, ds_state, status=None):
        status = status or self.status()
        with mock.patch.object(daemon, "run_json_cmd", return_value=(0, dict(status))):
            return daemon.check_standby_epoch_guard("grailctl", str(self.cfg_path), "vol", "a", ds_state, {})

    def handover(self):
        return self.path.with_name("promote_handover.json")

    def test_long_outage_after_commit_is_adopted(self):
        self.ambiguous_promote()
        ds = {"known_epoch": self.known}
        safe, reason, st = self.guard(ds)
        st_adopt = st.get("_adopt_own_epoch")
        self.assertTrue(safe, reason)
        self.assertEqual(st_adopt, self.known + 1)
        ds["known_epoch"] = st_adopt  # the caller records the adopted epoch
        # Later cycles: known already adopted, status still fenced because local epoch lags.
        safe, reason, _ = self.guard(ds)
        self.assertTrue(safe, reason)

    def test_killed_promote_after_commit_is_adopted(self):
        self.ambiguous_promote(kill=True)
        ds = {"known_epoch": self.known}
        safe, reason, st = self.guard(ds)
        self.assertTrue(safe, reason)
        self.assertEqual(st.get("_adopt_own_epoch"), self.known + 1)

    def test_foreign_promote_still_pauses(self):
        self.ambiguous_promote()
        self.store.promote_epoch("vol", "b")
        ds = {"known_epoch": self.known}
        safe, reason, _ = self.guard(ds)
        self.assertFalse(safe)
        self.assertTrue(reason.startswith("standby_took_over"), reason)
        self.assertEqual(ds["known_epoch"], self.known)

    def test_same_host_other_attempt_still_pauses(self):
        self.ambiguous_promote()
        self.store.promote_epoch("vol", "a")
        ds = {"known_epoch": self.known}
        safe, reason, _ = self.guard(ds)
        self.assertFalse(safe)
        self.assertTrue(reason.startswith("epoch_moved_externally"), reason)

    def test_stale_evidence_still_pauses(self):
        # Handover from the earlier successful promote, owner moved by someone else on this host? Use foreign id.
        self.store.promote_epoch("vol", "a")
        ds = {"known_epoch": self.known}
        safe, reason, _ = self.guard(ds)
        self.assertFalse(safe)
        self.assertTrue(reason.startswith("epoch_moved_externally"), reason)

    def test_missing_handover_still_pauses(self):
        self.ambiguous_promote()
        self.handover().unlink()
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertFalse(safe)
        self.assertTrue(reason.startswith("epoch_moved_externally"), reason)

    def test_mounted_volume_is_not_adopted(self):
        self.ambiguous_promote()
        st = self.status()
        st["mounted"] = True
        safe, reason, _ = self.guard({"known_epoch": self.known}, st)
        self.assertFalse(safe)

    def test_status_without_promote_id_still_pauses(self):
        self.ambiguous_promote()
        st = self.status()
        st.pop("r2_promote_id")
        safe, reason, _ = self.guard({"known_epoch": self.known}, st)
        self.assertFalse(safe)

    def test_inconsistent_local_state_still_pauses(self):
        self.ambiguous_promote()
        local = json.loads(self.path.read_text())
        local["epoch"] = self.known + 5
        self.path.write_text(json.dumps(local))
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertFalse(safe)

    def test_other_backend_still_pauses(self):
        self.ambiguous_promote()
        cfg = json.loads(self.cfg_path.read_text())
        cfg["bucket"] = "other-bucket"
        self.cfg_path.write_text(json.dumps(cfg))
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertFalse(safe)

    def test_known_epoch_not_attempt_start_still_pauses(self):
        self.ambiguous_promote()
        safe, reason, _ = self.guard({"known_epoch": self.known - 1})
        self.assertFalse(safe)

    def test_status_json_includes_promote_id(self):
        self.assertEqual(self.status()["r2_promote_id"], self.store.get_owner("vol")[0]["promote_id"])

    def test_log_fencing_still_pauses(self):
        self.ambiguous_promote()
        self.log_fenced = True
        st = self.status()
        self.assertTrue(st["fenced"])
        self.assertFalse(st["fenced_epoch_lag_only"])
        safe, reason, _ = self.guard({"known_epoch": self.known}, st)
        self.assertFalse(safe)

    def test_registry_fenced_status_still_pauses(self):
        self.ambiguous_promote()
        local = json.loads(self.path.read_text())
        local["status"] = "fenced"
        self.path.write_text(json.dumps(local))
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertFalse(safe)

    def test_status_without_fencing_cause_still_pauses(self):
        self.ambiguous_promote()
        st = self.status()
        st.pop("fenced_epoch_lag_only")
        safe, reason, _ = self.guard({"known_epoch": self.known}, st)
        self.assertFalse(safe)

    def test_dead_recorded_pid_does_not_block_adoption(self):
        self.ambiguous_promote()
        local = json.loads(self.path.read_text())
        local["srv_pid"] = 2**22 + 12345  # above pid_max on Linux: /proc entry cannot exist
        local["srv_starttime"] = 1
        self.path.write_text(json.dumps(local))
        self.assertFalse(Path(f"/proc/{local['srv_pid']}").exists())
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertTrue(safe, reason)

    def test_live_recorded_pid_blocks_adoption(self):
        self.ambiguous_promote()
        local = json.loads(self.path.read_text())
        local["srv_pid"] = os.getpid()
        self.path.write_text(json.dumps(local))
        safe, reason, _ = self.guard({"known_epoch": self.known})
        self.assertFalse(safe)

    def real_status(self):
        self.cfg.setdefault("budget", dict(class_a_warn=100, class_a_hard_limit=200))
        self.emit.reset_mock()
        ctl.cmd_status(ctl.build_parser().parse_args(["status", "--dataset", "vol", "--json"]),
                       self.cfg, {"pitr_enabled": True})
        return self.emit.call_args.args[0]

    def test_real_status_reports_promote_id_and_fencing_cause(self):
        s = self.real_status()
        self.assertEqual(s["r2_promote_id"], self.store.get_owner("vol")[0]["promote_id"])
        self.assertFalse(s["fenced"])
        self.ambiguous_promote()
        s = self.real_status()
        self.assertEqual(s["r2_promote_id"], self.store.get_owner("vol")[0]["promote_id"])
        self.assertTrue(s["fenced"])
        self.assertTrue(s["fenced_epoch_lag_only"])
        safe, reason, _ = self.guard({"known_epoch": self.known}, s)
        self.assertTrue(safe, reason)
        local = json.loads(self.path.read_text())
        local["status"] = "fenced"
        self.path.write_text(json.dumps(local))
        s = self.real_status()
        self.assertTrue(s["fenced"])
        self.assertFalse(s["fenced_epoch_lag_only"])
        safe, reason, _ = self.guard({"known_epoch": self.known}, s)
        self.assertFalse(safe)


if __name__ == "__main__":
    unittest.main()
