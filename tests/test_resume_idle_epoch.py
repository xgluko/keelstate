#!/usr/bin/env python3
"""Regression tests: operator resume reconciles a stale known_epoch of an idle dataset.

Roadmap 0.1.4 item 7. Uses the simulated watch loop of test_deferred_pitr_daemon,
with a status command that reports fencing the way real grailctl status does:
fenced when the remote epoch is above the local registry epoch or the remote owner
is another host, including for an unmounted local volume.
"""
import json
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import test_deferred_pitr_daemon as base  # noqa: E402
if "--daemon" in sys.argv:
    base.DAEMON = str(Path(sys.argv[sys.argv.index("--daemon") + 1]).resolve())
    del sys.argv[sys.argv.index("--daemon"):sys.argv.index("--daemon") + 2]

DS = base.DS
HOST = base.HOST


class ResumeSim(base.Sim):
    def __init__(self):
        super().__init__()
        self.status_fails = False
        orig = self.command

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and self.status_fails:
                self.calls.append(("status", c))
                return 1, {"ok": False, "error": "simulated status failure"}
            rc, out = orig(cmd, env, timeout)
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                local = self.vol.get("epoch")
                fenced = local is not None and (
                    int(self.r2_epoch) > int(local) or (self.owner and self.owner != HOST))
                out = dict(out, fenced=bool(fenced), local_epoch=local)
            return rc, out
        self.command = command

    def idle_after_external_same_host_promote(self):
        """Idle, unmounted dataset whose known_epoch was left behind by a promote on this host."""
        self.legacy_unmounted()
        self.no_pending_snapshot()
        # Option-M style promote --reuse-if-owner on this host: owner.json and the local
        # registry move to epoch 10, the daemon state still records known_epoch 9.
        self.r2_epoch = 10
        self.vol.update(status="unmounted", epoch=10)
        self.save_vol()

    def idle_after_failback(self):
        """Standby promoted (epoch 10) and released back to this host; local registry is still 9."""
        self.legacy_unmounted()
        self.no_pending_snapshot()
        self.r2_epoch = 10
        self.owner = HOST
        self.vol.update(status="unmounted", epoch=9)
        self.save_vol()

    def no_pending_snapshot(self):
        # Snapshot taken after the last flush: nothing deferred is waiting, the dataset is idle.
        self.vol["pitr_last_snapshot_ts"] = base.T0 + 400
        self.save_vol()

    def live_resume(self):
        (self.statep.parent / "resume-requests.json").write_text(json.dumps([DS]))

    def offline_resume(self):
        st = json.loads(self.statep.read_text())
        d = st["datasets"].setdefault(DS, {})
        d.pop("paused_reason", None)
        d["resume_accept_epoch"] = True
        self.statep.write_text(json.dumps(st))

    def events_list(self):
        if not self.events.exists():
            return []
        return [json.loads(l) for l in self.events.read_text().splitlines() if l.strip()]


class ResumeIdleEpochTests(unittest.TestCase):
    def setUp(self):
        self.sim = ResumeSim()
        self.addCleanup(self.sim.close)

    def test_live_resume_of_idle_dataset_reconciles_known_epoch(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 10, s.ds())
        self.assertNotIn("paused_reason", s.ds())
        self.assertNotIn("promote", s.ops())

    def test_offline_resume_of_idle_dataset_reconciles_known_epoch_at_startup(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.offline_resume()
        s.at(5000)
        s.at(5040)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 10, s.ds())
        self.assertNotIn("paused_reason", s.ds())

    def test_idle_resume_then_later_change_syncs_without_pause(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "after resume"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("paused_reason", s.ds())
        self.assertEqual(s.live.get("image.png"), "after resume")

    def test_failback_clean_unmount_resume_is_accepted(self):
        # Local registry epoch 9, remote epoch 10, same owner, unmounted: status says fenced.
        s = self.sim
        s.idle_after_failback()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(7600)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertIn("promote", s.ops())
        self.assertGreaterEqual(s.ds().get("known_epoch"), 10)

    def test_failback_offline_resume_is_accepted(self):
        s = self.sim
        s.idle_after_failback()
        s.offline_resume()
        s.at(5000)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(7600)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertIn("promote", s.ops())

    def test_resume_does_not_adopt_epoch_owned_by_foreign_host(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.owner = "standby"
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "while foreign"))
        s.at(6400)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 9, s.ds())
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("flush", s.ops())

    def test_offline_resume_does_not_adopt_epoch_owned_by_foreign_host(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.owner = "standby"
        s.offline_resume()
        s.at(5000)
        s.at(5040)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 9, s.ds())
        self.assertNotIn("promote", s.ops())

    def test_transient_status_at_resume_is_retried_on_later_cycle(self):
        s = self.sim
        s.idle_after_external_same_host_promote()

        def resume():
            s.status_fails = True
            s.live_resume()
        s.at(5000, resume)
        s.at(5010, lambda: setattr(s, "status_fails", False))
        s.at(5060)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 10, s.ds())
        self.assertNotIn("resume_reconcile_pending", s.ds())

    def test_epoch_moved_again_after_resume_before_sync_pauses(self):
        # Resume reconciled epoch 10. Before the next sync the dataset moved on to epoch 12
        # and is owned by this host again: that later move was not approved by the resume.
        s = self.sim
        s.idle_after_failback()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(5500, lambda: setattr(s, "r2_epoch", 12))
        s.at(6000, lambda: s.write("image.png", "after second move"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertIn("paused_reason", s.ds(), s.ds())
        self.assertNotIn("promote", s.ops())

    def test_restart_after_resume_does_not_adopt_later_epoch(self):
        s = self.sim
        s.idle_after_failback()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.run()
        self.assertEqual(s.ds().get("resume_epoch"), 10, s.ds())
        s.r2_epoch = 12
        s.at(6000)
        s.at(6040)
        s.run()  # daemon restart: offline reconciliation must not adopt epoch 12
        self.assertEqual(s.ds().get("known_epoch"), 10, s.ds())
        self.assertEqual(s.ds().get("resume_epoch"), 10, s.ds())

    def test_genuine_fence_on_unmounted_volume_is_not_accepted(self):
        # local epoch equals the remote epoch, but the local state is marked fenced.
        s = self.sim
        s.idle_after_external_same_host_promote()
        st = json.loads(s.statep.read_text())
        st["datasets"][DS]["known_epoch"] = 10  # daemon already knew epoch 10
        s.statep.write_text(json.dumps(st))
        s.vol["status"] = "fenced"
        s.save_vol()
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                out = dict(out, fenced=True, mount_state="fenced")
            return rc, out
        s.command = command
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "after resume"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_once_mode_resume_dataset_failback_unchanged_source_not_paused(self):
        s = self.sim
        s.idle_after_failback()
        s.daemon_mode = "once"
        s.offline_resume()
        s.at(5000)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.ds())
        self.assertEqual(s.ds().get("known_epoch"), 10, s.ds())


    def test_transient_promote_failure_keeps_failback_resume_for_retry(self):
        s = self.sim
        s.idle_after_failback()
        st = {"failed": False}
        orig = s.command

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "promote" and not st["failed"]:
                st["failed"] = True
                s.calls.append(("promote", c))
                return 5, {"reason": "owner_check_failed"}
            return orig(cmd, env, timeout)
        s.command = command
        s.at(5000, s.live_resume)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(8000)
        s.at(9000)
        s.at(10000)
        s.run()
        self.assertTrue(st["failed"])
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertGreaterEqual(s.ops().count("promote"), 2, s.ops())
        self.assertEqual(s.live.get("image.png"), "after failback")

    def test_unreconciled_resume_does_not_bypass_genuine_fence(self):
        # Resume while the standby owns the dataset: nothing is reconciled.
        # Later this host owns it again, but the local state is genuinely fenced.
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.owner = "standby"
        s.at(5000, s.live_resume)
        s.at(5040)

        def back_and_fenced():
            s.owner = HOST
            s.r2_epoch = 12
            s.vol["epoch"] = 12
            s.save_vol()
        s.at(5500, back_and_fenced)
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0 and s.owner == HOST and s.r2_epoch == 12:
                out = dict(out, fenced=True, mount_state="fenced", fenced_reason="lease_expired")
            return rc, out
        s.command = command
        s.at(6000, lambda: s.write("image.png", "after"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())

    def test_second_offline_resume_reconciles_new_epoch(self):
        s = self.sim
        s.idle_after_failback()
        s.at(5000, s.live_resume)
        s.at(5040)
        s.run()
        self.assertEqual(s.ds().get("resume_epoch"), 10, s.ds())
        # Daemon stopped; epoch moved to 12; operator runs offline resume again.
        s.r2_epoch = 12
        s.vol["epoch"] = 12
        s.save_vol()
        st = json.loads(s.statep.read_text())
        d = st["datasets"][DS]
        d["resume_accept_epoch"] = True
        d.pop("resume_epoch", None)  # what keelstate-sync-daemon.sh resume now does
        d["failures"] = 0
        s.statep.write_text(json.dumps(st))
        s.at(6000)
        s.at(6040)
        s.run()
        self.assertEqual(s.ds().get("known_epoch"), 12, s.ds())
        self.assertEqual(s.ds().get("resume_epoch"), 12, s.ds())


    def test_mounted_fenced_writer_is_not_exported_after_resume(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.vol.update(status="mounted", epoch=9)
        s.save_vol()
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                out = dict(out, mounted=True, fenced=True, mount_state="fenced", fenced_reason="lease_expired")
            return rc, out
        s.command = command
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "x"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("export", s.ops())
        self.assertNotIn("promote", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_missing_known_epoch_still_pauses_on_later_epoch_move(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        st = json.loads(s.statep.read_text())
        st["datasets"][DS].pop("known_epoch", None)
        s.statep.write_text(json.dumps(st))
        s.at(5000, s.live_resume)
        s.at(5040)

        def moved():
            s.r2_epoch = 12
            s.vol["epoch"] = 12
            s.save_vol()
        s.at(5500, moved)
        s.at(6000, lambda: s.write("image.png", "y"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_repeated_live_resume_keeps_failback_accepted(self):
        s = self.sim
        s.idle_after_failback()
        s.at(5000, s.live_resume)
        s.at(5040, s.live_resume)
        s.at(5080)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(7600)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertIn("promote", s.ops())


    def test_unmounted_genuine_fence_with_current_local_epoch_is_not_accepted(self):
        # known 9, local epoch 10 == remote epoch 10, explicit lease_expired fence.
        s = self.sim
        s.idle_after_external_same_host_promote()
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                out = dict(out, fenced=True, fenced_reason="lease_expired")
            return rc, out
        s.command = command
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "x"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())


    # known_epoch absent before the resume: the failback comparison used to be skipped,
    # and a legitimate unmounted failback paused with local_mount_fenced.
    def drop_known(self, s):
        st = json.loads(s.statep.read_text())
        st["datasets"].setdefault(DS, {}).pop("known_epoch", None)
        s.statep.write_text(json.dumps(st))

    def test_failback_resume_without_known_epoch_is_accepted(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(7600)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertIn("promote", s.ops())
        self.assertGreaterEqual(s.ds().get("known_epoch"), 10)

    def test_failback_offline_resume_without_known_epoch_is_accepted(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.offline_resume()
        s.at(5000)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.at(7600)
        s.run()
        self.assertNotIn("paused_reason", s.ds(), s.events_list())
        self.assertIn("promote", s.ops())

    def test_failback_without_known_epoch_and_without_resume_still_pauses(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.at(5000)
        s.at(6000, lambda: s.write("image.png", "after failback"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_resume_without_known_epoch_still_pauses_on_later_epoch_move(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.at(5000, s.live_resume)
        s.at(5040)

        def moved():
            s.r2_epoch = 12
            s.vol["epoch"] = 12
            s.save_vol()
        s.at(5500, moved)
        s.at(6000, lambda: s.write("image.png", "y"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_resume_without_known_epoch_does_not_adopt_foreign_owner(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.owner = "other-host"
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "y"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertTrue(str(s.ds().get("paused_reason", "")).startswith("standby_took_over"), s.ds())

    def test_resume_without_known_epoch_pauses_when_foreign_owner_arrives_later(self):
        s = self.sim
        s.idle_after_failback()
        self.drop_known(s)
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(5500, lambda: setattr(s, "owner", "other-host"))
        s.at(6000, lambda: s.write("image.png", "y"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_unmounted_genuine_fence_without_known_epoch_is_not_accepted(self):
        # local epoch 10 == remote epoch 10, explicit lease_expired fence.
        s = self.sim
        s.idle_after_external_same_host_promote()
        self.drop_known(s)
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                out = dict(out, fenced=True, fenced_reason="lease_expired")
            return rc, out
        s.command = command
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "x"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("export", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())

    def test_mounted_fenced_writer_without_known_epoch_is_not_exported_after_resume(self):
        s = self.sim
        s.idle_after_external_same_host_promote()
        s.vol.update(status="mounted", epoch=9)
        s.save_vol()
        self.drop_known(s)
        orig = s.command

        def command(cmd, env, timeout=120):
            rc, out = orig(cmd, env, timeout)
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                out = dict(out, mounted=True, fenced=True, mount_state="fenced", fenced_reason="lease_expired")
            return rc, out
        s.command = command
        s.at(5000, s.live_resume)
        s.at(5040)
        s.at(6000, lambda: s.write("image.png", "x"))
        s.at(6400)
        s.at(7000)
        s.run()
        self.assertNotIn("export", s.ops())
        self.assertNotIn("promote", s.ops())
        self.assertIn("paused_reason", s.ds(), s.ds())


class ResumeGenuineFenceTests(unittest.TestCase):
    """A failback resume accepts a clean unmount, but never a genuine fence."""

    FENCES = ("lease_expired", "recorded", "log", "remount_required")

    def scenario(self, drop, owner, fence, mode="live", late=False):
        s = ResumeSim()
        try:
            s.idle_after_failback()
            s.owner = HOST if owner == "self" else owner
            original = {"initial.txt": "written by standby", "standby-only.txt": "standby data"}
            s.live = dict(original)
            orig = s.command

            def command(cmd, env, timeout=120):
                c = [str(x) for x in cmd]
                if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "promote":
                    # The real controller acquires an existing record with a CAS on the epoch.
                    s.calls.append(("promote", c))
                    if int(s.option(c, "--expect-epoch")) != s.r2_epoch:
                        return 4, {"reason": "fenced"}
                    s.r2_epoch += 1
                    s.owner = HOST
                    s.vol.update(status="mounted", epoch=s.r2_epoch)
                    s.save_vol()
                    return 0, {"epoch": s.r2_epoch}
                rc, out = orig(cmd, env, timeout)
                if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                    active = fence != "clean" and s.vol.get("status") != "mounted"
                    if late and s.now < base.T0 + 5500:
                        active = False
                    recorded = active and fence in ("recorded", "log")
                    foreign = bool(s.owner and s.owner != HOST)
                    lagged = s.vol.get("epoch") is not None and s.r2_epoch > int(s.vol["epoch"])
                    fenced = bool(recorded or lagged or foreign)
                    mount_state = s.vol.get("status", "unmounted")
                    extra = {}
                    if active and fence == "recorded":
                        mount_state = "fenced"
                        extra["fenced_reason"] = "zerofs_fenced"
                    elif active and fence in ("lease_expired", "remount_required"):
                        mount_state = "fenced"
                        extra.update(fenced_reason=fence, remount_required=True)
                    extra.update(
                        fenced=fenced,
                        fenced_epoch_lag_only=bool(fenced and lagged and not recorded and not foreign),
                        mount_state=mount_state,
                    )
                    out = dict(out, **extra)
                return rc, out

            s.command = command
            if drop:
                state = json.loads(s.statep.read_text())
                state["datasets"][DS].pop("known_epoch", None)
                s.statep.write_text(json.dumps(state))
            if mode == "offline":
                s.offline_resume()
                s.at(5000)
            else:
                s.at(5000, s.live_resume)
            s.at(5040)
            s.at(6000, lambda: s.write("image.png", "local change"))
            s.at(6400)
            if mode == "repeated":
                s.at(6800, s.live_resume)
                s.at(6850)
            s.at(7000)
            s.at(7600)
            s.run()
            return dict(s.ds()), list(s.ops()), dict(s.live), original
        finally:
            s.close()

    def assert_blocked(self, drop, owner, fence, mode="live", late=False):
        with self.subTest(drop=drop, owner=owner, fence=fence, mode=mode, late=late):
            state, ops, remote, original = self.scenario(drop, owner, fence, mode, late)
            self.assertNotIn("promote", ops)
            self.assertNotIn("export", ops)
            self.assertTrue(str(state.get("paused_reason", "")).startswith("local_mount_fenced"), state)
            self.assertEqual(remote, original)

    def test_genuine_fence_with_known_epoch_stays_paused(self):
        for owner in ("self", None):
            for fence in self.FENCES:
                self.assert_blocked(False, owner, fence)

    def test_genuine_fence_without_known_epoch_stays_paused(self):
        for owner in ("self", None):
            for fence in self.FENCES:
                self.assert_blocked(True, owner, fence)

    def test_offline_late_and_repeated_resume_do_not_bypass_fence(self):
        for drop in (False, True):
            self.assert_blocked(drop, None, "lease_expired", mode="offline")
            self.assert_blocked(drop, None, "lease_expired", late=True)
            self.assert_blocked(drop, "self", "log", mode="repeated")

    def test_clean_failback_still_syncs_with_and_without_known_epoch(self):
        for drop in (False, True):
            for mode in ("live", "offline"):
                for owner in ("self", None):
                    with self.subTest(drop=drop, mode=mode, owner=owner):
                        state, ops, remote, _ = self.scenario(drop, owner, "clean", mode)
                        self.assertNotIn("paused_reason", state, state)
                        self.assertIn("promote", ops)
                        self.assertEqual(remote.get("image.png"), "local change")


if __name__ == "__main__":
    unittest.main(verbosity=2)
