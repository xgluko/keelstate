#!/usr/bin/env python3
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
"""Isolated regression tests for deferred PITR snapshots.
Runs the daemon's real watch loop with synthetic files and fake storage commands.
Usage: python3 test_deferred_pitr.py [--daemon PATH] [--grailctl PATH]
"""
import argparse
import ast
import builtins
import contextlib
import datetime
import io
import json
import os
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from typing import Any, Dict, Optional

HERE = Path(__file__).resolve().parent
DAEMON = str(HERE.parent / "fleet/keelstate-watch-sync.py")
GRAILCTL = str(HERE.parent / "bin/grailctl")
DS = "test-dataset"
HOST = "test-host"
T0 = 1798861375.818559

class StopLoop(BaseException):
    pass

class Sim:
    def __init__(self, enabled=True):
        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-regression-")
        self.root = Path(self.tmp.name)
        self.now = T0
        self.enabled = enabled
        self.source = self.root / "source"
        self.source.mkdir()
        self.db = self.root / "synthetic.db"
        self.db.write_text("db0")
        self.registry = self.root / "registry"
        self.vp = self.registry / "workspaces" / DS / "state.json"
        self.vp.parent.mkdir(parents=True)
        self.statep = self.root / "watch/state.json"
        self.statep.parent.mkdir()
        self.events = self.root / "watch/watch-sync-events.jsonl"
        self.config = self.root / "config.json"
        self.manifest = self.root / "manifest.json"
        self.migrate = self.root / "migrate.py"
        self.config.write_text(json.dumps({
            "host_id": HOST, "registry_dir": str(self.registry),
            "datasets": {DS: {"pitr_enabled": enabled, "pitr_interval_secs": 900,
                              "pitr_source_dir": str(self.root / "mnt/data")}}
        }))
        mf = {"datasets": [{"dataset_id": DS, "sources": [
            {"path": str(self.source), "filter_profile": "agent_data"}],
            "sqlite_dbs": [{"source": str(self.db)}]}]}
        self.manifest.write_text(json.dumps(mf))
        self.vol = {"status": "unmounted", "host_id": HOST, "epoch": 9}
        self.save_vol()
        self.live = {}
        self.snapshot = None
        self.snapshots = []
        self.calls = []
        self.owner = HOST
        self.r2_epoch = 9
        self.budget = True
        self.fail_snapshot = False
        self.race_on_flush = False
        self.actions = []
        self.write("initial.txt", "initial")
        self.hook = self.load_hook()

    def close(self):
        self.tmp.cleanup()

    def save_vol(self):
        self.vp.write_text(json.dumps(self.vol))

    def write(self, name, value):
        p = self.source / name
        p.write_text(value)
        os.utime(p, (self.now, self.now))

    def iso(self):
        return datetime.datetime.fromtimestamp(self.now).astimezone().replace(microsecond=0).isoformat()

    def load_hook(self):
        src = Path(GRAILCTL).read_text()
        if "def cmd_flush" not in src:
            # grailctl became a launcher; the implementation lives in lib/grailctl_cli.py.
            src = (HERE.parent / "lib" / "grailctl_cli.py").read_text()
        tree = ast.parse(src)
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "cmd_flush")
        start = next(i for i,n in enumerate(fn.body)
                     if isinstance(n, ast.Assign) and any(isinstance(t,ast.Name) and t.id=="pitr_result" for t in n.targets))
        end = next(i for i,n in enumerate(fn.body)
                   if isinstance(n, ast.AnnAssign) and isinstance(n.target,ast.Name) and n.target.id=="out_payload")
        body = fn.body[start:end]
        wrapper = ast.parse("def hook(args, cfg, ds, st):\n    pass\n").body[0]
        wrapper.body = ast.parse(
            "dataset_id = args.dataset\n"
            "pitr_enabled = ds['pitr_enabled']\n"
            "spath = 'unused'\n"
            "_flush_base = dict(st)\n"
            "reset_generation = 0\n"
            "conf_epoch = st['epoch']\n").body + body + ast.parse("return pitr_result").body
        sim = self

        class Store:
            def snapshot(self, source, **kw):
                if sim.fail_snapshot:
                    raise RuntimeError("synthetic snapshot failure")
                if sim.owner != HOST or kw.get("expected_epoch") != sim.r2_epoch:
                    raise RuntimeError("fenced")
                if sim.snapshot == sim.live:
                    return {"skipped": True, "reason": "unchanged"}
                sim.snapshot = dict(sim.live)
                txg = len(sim.snapshots) + 1
                sim.snapshots.append(dict(sim.live))
                return {"skipped": False, "uberblock": {"txg": txg}}

        def merge(spath, base, updated):
            for k in ("pitr_last_snapshot_ts", "pitr_head_txg"):
                if k in updated and (k not in base or updated[k] != base[k]):
                    sim.vol[k] = updated[k]
            sim.save_vol()

        lib = types.SimpleNamespace(
            redact_secrets=lambda s, cfg: s,
            workspace_lock=lambda *a, **k: contextlib.nullcontext(),
            state_write_lock=lambda *a, **k: contextlib.nullcontext(),
            history_lock=lambda *a, **k: contextlib.nullcontext())
        ns = dict(globals(), pitr_lib=types.SimpleNamespace(PitrUnavailableError=type("PitrUnavailableError",(Exception,),{})), time=types.SimpleNamespace(time=lambda: sim.now), lib=lib,
                  _pitr_hook_source_skip_reason=lambda *a: None if sim.vol["status"]=="mounted" else "volume_not_mounted",
                  _enforce_storage_binding=lambda *a: None,
                  _same_flush_instance=lambda *a: True,
                  _refuse_unmounted_snapshot_source=lambda *a: None,
                  _make_pitr_store=lambda *a, **k: Store(),
                  _merge_flush_state=merge, GrailError=type("GrailError",(RuntimeError,),{"reason":None}))
        mod = ast.Module(body=[wrapper], type_ignores=[])
        ast.fix_missing_locations(mod)
        exec(compile(mod, GRAILCTL, "exec"), ns)
        return ns["hook"]

    def option(self, cmd, name, default=None):
        return cmd[cmd.index(name)+1] if name in cmd else default

    def flush(self, interval=None, epoch=None):
        if self.vol["status"] != "mounted":
            return 6, {"ok": False, "reason": "not_mounted"}
        if self.race_on_flush:
            self.race_on_flush = False
            self.owner = "standby"
            self.r2_epoch += 1
        if self.owner != HOST or self.r2_epoch != self.vol["epoch"] or (epoch is not None and int(epoch) != self.vol["epoch"]):
            return 4, {"ok": False, "reason": "fenced"}
        self.vol["flushed_at"] = self.iso()
        self.save_vol()
        args = types.SimpleNamespace(dataset=DS, pitr_interval_secs=None if interval is None else int(interval))
        result = self.hook(args, {"registry_dir": str(self.registry)}, {"pitr_enabled": self.enabled, "pitr_interval_secs": 900,
                                     "pitr_source_dir": str(self.root / "mnt/data"), "pitr_tier": "hot"}, self.vol)
        return 0, {"ok": True, "pitr": result}

    def command(self, cmd, env, timeout=120):
        cmd = [str(x) for x in cmd]
        if len(cmd)>1 and cmd[1] == str(self.migrate):
            op = "export"
        elif cmd[0] == "fake-grailctl":
            op = cmd[1]
        else:
            raise AssertionError(f"unexpected command: {cmd}")
        self.calls.append((op, cmd))
        if op == "status":
            return 0, {"r2_ok": True, "r2_owner": self.owner, "r2_epoch": self.r2_epoch,
                       "mounted": self.vol["status"]=="mounted"}
        if op == "promote":
            if self.owner != HOST or int(self.option(cmd,"--expect-epoch")) != self.r2_epoch:
                return 4, {"reason": "fenced"}
            self.r2_epoch += 1
            self.vol.update(status="mounted", epoch=self.r2_epoch)
            self.save_vol()
            return 0, {"epoch": self.r2_epoch}
        if op == "unmount":
            self.vol["status"] = "unmounted"
            self.save_vol()
            return 0, {"flushed": True}
        if op == "flush":
            return self.flush(self.option(cmd,"--pitr-interval-secs"), self.option(cmd,"--epoch"))
        if op == "export":
            current = {p.name:p.read_text() for p in self.source.iterdir() if p.is_file()}
            current["__db"] = self.db.read_text()
            if current == self.live:
                return 0, {"files_copied":0,"files_deleted":0,"files_unchanged_skipped":len(current)}
            copied = sum(1 for k,v in current.items() if k!="__db" and self.live.get(k)!=v)
            deleted = sum(1 for k in self.live if k not in current)
            self.live = current
            rc, out = self.flush()
            if rc:
                return 5, {"error":f"flush_barrier_failed_rc={rc}"}
            return 0, {"files_copied":copied,"files_deleted":deleted,"files_unchanged_skipped":0}
        raise AssertionError(op)

    def at(self, offset, fn=None):
        self.actions.append((T0+offset, fn))

    def run(self, daemon=None):
        path = Path(daemon or DAEMON)
        mod = types.ModuleType("daemon_under_test")
        mod.__file__ = str(path)
        tree = ast.parse(path.read_text())
        main = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="main")
        budget = next(n for n in main.body if isinstance(n,ast.FunctionDef) and n.name=="check_budget_ok")
        budget.body = ast.parse(
            "ok = _sim_budget()\n"
            "state['budget_tier'] = 'normal' if ok else 'paused_hard_limit'\n"
            "state['budget_effective_interval_secs'] = 300 if ok else None\n"
            "return ok, 0\n").body
        ast.fix_missing_locations(tree)
        mod.__dict__["_sim_budget"] = lambda: self.budget
        exec(compile(tree,str(path),"exec"),mod.__dict__)
        sim = self
        actions = list(self.actions)
        self.actions = []
        self.now, first = actions.pop(0)
        if first:
            first()

        def sleep(_):
            if not actions:
                raise StopLoop()
            sim.now, fn = actions.pop(0)
            if fn:
                fn()

        proxy = types.SimpleNamespace(**{k:getattr(time,k) for k in dir(time) if not k.startswith("__")})
        proxy.time = lambda: sim.now
        proxy.sleep = sleep
        mod.time = proxy
        mod.load_bundle_once = lambda *a, **k: {}
        mod.run_json_cmd = self.command

        real_open = builtins.open
        def fake_open(file, *a, **k):
            if str(file)=="/proc/self/mountinfo":
                if sim.vol["status"]=="mounted":
                    return io.StringIO(f"1 0 0:1 / {sim.root / 'mnt' / DS} rw - fuse.zerofs zerofs rw\n")
                return io.StringIO("")
            return real_open(file,*a,**k)
        mod.__dict__["__builtins__"] = dict(vars(builtins), open=fake_open)
        argv = [str(path),"--manifest",str(self.manifest),"--config",str(self.config),
                "--target-root",str(self.root/"mnt"),"--state-file",str(self.statep),
                "--grailctl","fake-grailctl","--migrate-script",str(self.migrate),
                "--mode",getattr(self,"daemon_mode","watch"),"--debounce-secs","0","--max-dirty-age-secs","300",
                "--min-sync-interval-secs","300","--idle-unmount-secs",str(getattr(self,"idle_override",600)),
                "--max-hot-mounts","2","--poll-secs","20","--scrub-interval-secs","0",
                "--cheap-flags","--promote-profile","mirror"]
        old = sys.argv
        sys.argv = argv
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                mod.main()
        except StopLoop:
            pass
        finally:
            sys.argv = old
        # Release singleton descriptors opened by this simulated daemon.
        for name in os.listdir("/proc/self/fd"):
            try:
                if os.readlink("/proc/self/fd/"+name) == str(self.statep.with_suffix(".json.lock")):
                    os.close(int(name))
            except OSError:
                pass

    def ds(self):
        return json.loads(self.statep.read_text())["datasets"][DS]

    def ops(self):
        return [op for op,_ in self.calls]

    def legacy_unmounted(self):
        """Leave the exact kind of state produced by the old daemon."""
        self.now = T0
        mod = types.ModuleType("fingerprint")
        mod.__file__ = str(DAEMON); exec(compile(Path(DAEMON).read_text(),"fingerprint","exec"),mod.__dict__)
        self.live = {"initial.txt":"initial","__db":"db0","image.png":"synthetic image"}
        self.snapshot = {"initial.txt":"initial","__db":"db0"}
        self.snapshots = [dict(self.snapshot)]
        self.write("image.png","synthetic image")
        d = json.loads(self.manifest.read_text())["datasets"][0]
        fp = mod.dataset_fingerprint(d)
        self.vol.update(status="unmounted",pitr_last_snapshot_ts=T0,pitr_head_txg=1)
        self.now = T0+299
        self.vol["flushed_at"] = self.iso()
        self.save_vol()
        self.statep.write_text(json.dumps({"datasets":{DS:{
            "known_epoch":9,"mounted":False,"last_sync_ts":T0+296,"last_fp":fp,"failures":0}}}))

class Tests(unittest.TestCase):
    def setUp(self):
        self.sim = Sim()
        self.addCleanup(self.sim.close)

    def start_pair(self, kind="file"):
        s=self.sim
        def change():
            if kind=="delete":
                (s.source/"initial.txt").unlink()
            elif kind=="sqlite":
                s.db.write_text("db1")
            else:
                s.write("image.png","synthetic image")
        s.at(0)
        s.at(80,change)
        s.at(300)

    def check_early_unmount(self,kind):
        s=self.sim
        s.idle_override=310
        self.start_pair(kind)
        observed=[]
        s.at(609,lambda:observed.append(len(s.snapshots)))
        s.at(611)
        s.run()
        self.assertEqual(observed,[1])
        self.assertEqual(s.vol["status"],"unmounted")
        self.assertEqual(s.snapshot,s.live)
        self.assertEqual(len(s.snapshots),2)
        self.assertEqual(s.ops()[-1],"unmount")
        self.assertEqual(s.ops().count("promote"),1)
        self.assertNotIn("pitr_pending",s.ds())

    def test_periodic_flush_while_mounted(self):
        s=self.sim
        s.at(0)
        s.at(520,lambda:s.write("image.png","late image"))
        s.at(830)
        observed=[]
        s.at(899,lambda:observed.append(len(s.snapshots)))
        s.at(901)
        s.run()
        self.assertEqual(observed,[1])
        self.assertEqual(len(s.snapshots),2)
        self.assertEqual(s.snapshot,s.live)
        self.assertEqual(s.vol["status"],"mounted")
        self.assertNotIn("first_dirty_ts",s.ds())
        events=[json.loads(l) for l in s.events.read_text().splitlines()]
        self.assertTrue(any(e["event"]=="pitr_deferred_done" and not e["before_unmount"] for e in events))

    def test_unmount_before_deadline_snapshots_mounted_volume(self):
        self.check_early_unmount("file")
        self.assertIn("image.png",self.sim.snapshot)

    def test_incident_timeline_unmount_just_before_deadline(self):
        s=self.sim
        s.idle_override=590
        s.at(0)
        s.at(79,lambda:s.write("image.png","synthetic image"))
        s.at(307)
        s.at(897)  # idle unmount occurs before the 900 s cadence expires
        s.run()
        self.assertEqual(s.vol["status"],"unmounted")
        self.assertEqual(s.snapshot,s.live)
        self.assertEqual(len(s.snapshots),2)

    def test_deletion_is_covered(self):
        self.check_early_unmount("delete")
        self.assertNotIn("initial.txt",self.sim.snapshot)

    def test_sqlite_change_is_covered(self):
        self.check_early_unmount("sqlite")
        self.assertEqual(self.sim.snapshot["__db"],"db1")

    def test_existing_unmounted_backlog_recovered_after_restart(self):
        s=self.sim
        s.legacy_unmounted()
        s.at(5000)
        s.at(5601)
        s.run()
        self.assertEqual(s.snapshot,s.live)
        self.assertEqual(len(s.snapshots),2)
        self.assertEqual(s.ops().count("promote"),1)
        self.assertEqual(s.vol["status"],"unmounted")
        self.assertNotIn("pitr_pending",s.ds())

    def test_foreign_owner_does_not_flush_or_promote(self):
        s=self.sim
        s.legacy_unmounted()
        s.owner="standby"
        s.r2_epoch=10
        s.at(5000)
        s.run()
        self.assertIn("standby_took_over",s.ds().get("paused_reason",""))
        self.assertNotIn("promote",s.ops())
        self.assertNotIn("flush",s.ops())
        self.assertEqual(len(s.snapshots),1)

    def test_external_epoch_pauses(self):
        s=self.sim
        self.start_pair()
        def move():
            s.r2_epoch += 1
        s.at(310,move)
        s.at(901)
        s.run()
        self.assertIn("epoch_moved_externally",s.ds().get("paused_reason",""))
        self.assertEqual(len(s.snapshots),1)
        self.assertNotIn("flush",s.ops())

    def test_fencing_between_check_and_flush_pauses(self):
        s=self.sim
        self.start_pair()
        s.idle_override=310
        s.at(610,lambda:setattr(s,"race_on_flush",True))
        s.run()
        self.assertTrue(s.ds().get("paused_reason"))
        self.assertEqual(len(s.snapshots),1)
        self.assertIn("pitr_pending",s.ds())

    def test_failed_snapshot_retries_after_restart(self):
        s=self.sim
        self.start_pair()
        s.idle_override=310
        s.at(610,lambda:setattr(s,"fail_snapshot",True))
        s.run()
        self.assertEqual(len(s.snapshots),1)
        self.assertIn("pitr_pending",s.ds())
        s.fail_snapshot=False
        s.at(5000)
        s.at(5020)
        s.run()
        self.assertEqual(s.snapshot,s.live)
        self.assertNotIn("pitr_pending",s.ds())

    def test_budget_halt_defers_work(self):
        s=self.sim
        s.legacy_unmounted()
        s.budget=False
        s.at(5000)
        s.run()
        self.assertEqual(s.calls,[])
        s.budget=True
        s.at(5020)
        s.run()
        self.assertEqual(s.snapshot,s.live)

    def test_no_changes_do_not_create_extra_snapshots(self):
        s=self.sim
        s.at(0)
        s.at(601)
        s.at(2000)
        s.run()
        self.assertEqual(len(s.snapshots),1)
        self.assertEqual(s.ops().count("promote"),1)
        self.assertNotIn("flush",s.ops())

    def test_pitr_disabled(self):
        s=self.sim
        s.enabled=False
        c=json.loads(s.config.read_text())
        c["datasets"][DS]["pitr_enabled"]=False
        s.config.write_text(json.dumps(c))
        self.start_pair()
        s.at(901)
        s.at(2000)
        s.run()
        self.assertEqual(s.snapshots,[])
        self.assertNotIn("flush",s.ops())
        self.assertEqual(s.ops().count("promote"),1)

# ---------------------------------------------------------------------------
# Regression tests for the review findings on the deferred-snapshot port and
# for operator-resume epoch reconciliation (Grail dac0bcd).
# ---------------------------------------------------------------------------

class ReviewFindingTests(unittest.TestCase):
    def setUp(self):
        self.sim = Sim()
        self.addCleanup(self.sim.close)

    def events(self, s):
        if not s.events.exists():
            return []
        return [json.loads(l) for l in s.events.read_text().splitlines() if l.strip()]

    def crash_export_after(self, s, threshold):
        orig = s.command
        st = {"crashed": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[1] == str(s.migrate) and s.now >= T0 + threshold and not st["crashed"]:
                # partial in-place export, process dies before publishing
                st["crashed"] = True
                s.calls.append(("export", c))
                s.live = dict(s.live, **{"image.png": "TORN"})
                return 1, {"error": "simulated export crash"}
            if len(c) > 1 and c[1] == str(s.migrate) and st["crashed"] and s.live.get("image.png") == "TORN":
                s.live = dict(s.live, **{"image.png": "img"})  # rollback at next export
            return orig(cmd, env, timeout)
        s.command = command

    def test_f1_partial_failed_export_not_snapshotted(self):
        s = self.sim
        self.crash_export_after(s, 900)
        s.idle_override = 5000
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(920, lambda: s.write("image.png", "second"))
        s.at(950)
        s.at(970)
        s.at(990)
        s.at(1100)
        s.run()
        self.assertNotIn("TORN", [x.get("image.png") for x in s.snapshots], s.snapshots)
        self.assertEqual(s.snapshot.get("image.png"), "second")

    def priority_setup(self, s, idle):
        s.idle_override = idle
        mf = json.loads(s.manifest.read_text())
        mf["datasets"][0]["priority"] = True
        s.manifest.write_text(json.dumps(mf))
        orig = s.command

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if c[0] == "fake-grailctl" and c[1] == "cadence":
                s.calls.append(("cadence", c))
                if getattr(s, "ppause", False):
                    return 7, {"cadence": {"admitted": False, "reason": "hard_limit_reached"}}
                return 0, {"cadence": {"effective_interval_secs": 30, "debounce_secs": 10, "max_dirty_age_secs": 30}}
            return orig(cmd, env, timeout)
        s.command = command

    def run_priority(self, idle):
        s = self.sim
        self.priority_setup(s, idle)
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(905, lambda: setattr(s, "ppause", True))
        s.at(1000)
        s.at(1200)
        observed = []
        s.at(1300, lambda: observed.append(s.ops().count("flush")))
        s.at(1301, lambda: setattr(s, "ppause", False))
        s.at(1400)
        s.at(1500)
        s.run()
        return observed

    def test_f2_priority_pause_blocks_deferred_flush_while_mounted(self):
        observed = self.run_priority(100000)
        self.assertEqual(observed, [0])
        self.assertEqual(len(self.sim.snapshots), 2)
        self.assertEqual(self.sim.snapshot, self.sim.live)

    def test_f2_priority_pause_blocks_snapshot_before_unmount(self):
        observed = self.run_priority(310)
        self.assertEqual(observed, [0])
        self.assertEqual(self.sim.snapshot, self.sim.live)

    def stale_setup(self, s, status_mounted):
        orig = s.command
        stale = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if stale["on"] and c[0] == "fake-grailctl" and c[1] == "promote":
                stale["on"] = False
            if stale["on"] and c[0] == "fake-grailctl" and c[1] == "flush":
                s.calls.append(("flush", c))
                return 6, {"ok": False, "reason": "not_mounted"}
            if stale["on"] and c[0] == "fake-grailctl" and c[1] == "status":
                s.calls.append(("status", c))
                return 0, {"r2_ok": True, "r2_owner": s.owner, "r2_epoch": s.r2_epoch, "mounted": status_mounted}
            if stale["on"] and c[0] == "fake-grailctl" and c[1] == "unmount" and not status_mounted:
                s.calls.append(("unmount", c))
                return 6, {"ok": False, "reason": "not_mounted"}
            if stale["on"] and c[0] == "fake-grailctl" and c[1] == "unmount":
                stale["on"] = False  # dead server unmounted: mount is gone afterwards
            return orig(cmd, env, timeout)
        s.command = command

        def go():
            stale["on"] = True
            s.vol["status"] = "mounted"
            s.save_vol()
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(700, go)
        for k in range(8):
            s.at(901 + 200 * k)

    def test_f3_stale_mounted_recovers_without_pausing_owner(self):
        s = self.sim
        self.stale_setup(s, False)
        s.run()
        self.assertFalse(s.ds().get("paused_reason"))
        self.assertEqual(s.snapshot, s.live)

    def test_f3_flush_rc6_while_status_says_mounted_does_not_pause_owner(self):
        s = self.sim
        self.stale_setup(s, True)
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds().get("paused_reason"))

    def test_f4_source_empty_stops_retrying(self):
        s = self.sim
        s.idle_override = 100000
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        orig_hook = s.hook

        def hook(args, cfg, ds, st):
            if getattr(s, "empty", False):
                return {"ok": True, "skipped": True, "reason": "source_empty"}
            return orig_hook(args, cfg, ds, st)
        s.hook = hook
        s.at(905, lambda: setattr(s, "empty", True))
        for k in range(1, 10):
            s.at(905 + 400 * k)
        s.run()
        self.assertEqual(s.ops().count("flush"), 1)
        self.assertTrue(s.ds().get("pitr_empty_hold"))

    def test_f5_registry_from_env(self):
        s = self.sim
        cfg = json.loads(s.config.read_text())
        cfg.pop("registry_dir")
        s.config.write_text(json.dumps(cfg))
        os.environ["GRAIL_REGISTRY_DIR"] = str(s.registry)
        self.addCleanup(os.environ.pop, "GRAIL_REGISTRY_DIR", None)
        s.idle_override = 310
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(611)
        s.run()
        self.assertEqual(s.snapshot, s.live)

    def test_f6_context_disappears_between_reads(self):
        s = self.sim
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        orig = Path.read_text
        cnt = {"n": 0, "armed": False}

        def read_text(p, *a, **k):
            if cnt["armed"] and str(p) == str(s.vp):
                cnt["n"] += 1
                if cnt["n"] == 2:
                    raise OSError(2, "transiently missing")
            return orig(p, *a, **k)
        Path.read_text = read_text
        self.addCleanup(setattr, Path, "read_text", orig)
        s.at(901, lambda: cnt.update(armed=True))
        s.at(1300)
        s.at(1600)
        try:
            s.run()
        except Exception as e:
            self.fail(f"daemon crashed: {type(e).__name__}: {e}")
        cnt["armed"] = False
        self.assertEqual(s.snapshot, s.live)



    def test_dead_mount_rc6_retries_are_bounded(self):
        s = self.sim
        orig = s.command
        dead = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "flush":
                s.calls.append(("flush", c))
                return 6, {"ok": False, "reason": "not_mounted"}
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "status":
                s.calls.append(("status", c))
                return 0, {"r2_ok": True, "r2_owner": s.owner, "r2_epoch": s.r2_epoch, "mounted": True}
            return orig(cmd, env, timeout)
        s.command = command

        def go():
            dead["on"] = True
            s.vol["status"] = "mounted"
            s.save_vol()
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(700, go)
        for k in range(30):
            s.at(901 + 300 * k)
        s.run()
        self.assertLessEqual(s.ops().count("flush"), 7, s.ops())
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())

    def test_export_rc6_source_missing_is_not_fencing(self):
        s = self.sim
        orig = s.command
        fail = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if fail["on"] and len(c) > 1 and c[1] == str(s.migrate):
                s.calls.append(("export", c))
                return 6, {"ok": False, "error": "source_root_missing"}
            return orig(cmd, env, timeout)
        s.command = command
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(900, lambda: (fail.update(on=True), s.write("image.png", "second")))
        s.at(950)
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())

    def test_priority_pause_blocks_partial_export_repair(self):
        s = self.sim
        self.priority_setup(s, 100000)
        self.crash_export_after(s, 900)
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(920, lambda: s.write("image.png", "second"))
        s.at(950)
        s.at(960, lambda: setattr(s, "ppause", True))
        observed = []
        s.at(1000)
        s.at(1200)
        s.at(1300, lambda: observed.append(s.ops().count("export")))
        s.at(1301, lambda: setattr(s, "ppause", False))
        s.at(1400)
        s.at(1600)
        s.run()
        before_pause_end = None
        exports = [i for i, op in enumerate(s.ops()) if op == "export"]
        self.assertEqual(observed[0], 3, s.ops())
        self.assertGreater(s.ops().count("export"), 3, s.ops())

    def test_missing_source_does_not_block_eviction(self):
        s = self.sim
        orig = s.command
        fail = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if fail["on"] and len(c) > 1 and c[1] == str(s.migrate):
                s.calls.append(("export", c))
                return 6, {"ok": False, "error": "source_root_missing"}
            return orig(cmd, env, timeout)
        s.command = command
        s.idle_override = 310
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(900, lambda: (fail.update(on=True), s.write("image.png", "second")))
        s.at(950)
        s.at(1400)
        s.at(2000)
        s.run()
        self.assertFalse(s.ds().get("pitr_export_inconsistent"), s.ds())
        self.assertIn("unmount", s.ops(), s.ops())

    def test_dead_mount_with_failing_export_is_bounded(self):
        s = self.sim
        orig = s.command
        dead = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "flush":
                s.calls.append(("flush", c))
                return 6, {"ok": False, "reason": "not_mounted"}
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "status":
                s.calls.append(("status", c))
                return 0, {"r2_ok": True, "r2_owner": s.owner, "r2_epoch": s.r2_epoch, "mounted": True}
            if dead["on"] and len(c) > 1 and c[1] == str(s.migrate):
                s.calls.append(("export", c))
                return 2, {"ok": False, "error": "shadow_guard_blocked:target=/x resolves to fstype=ext4"}
            return orig(cmd, env, timeout)
        s.command = command

        def go():
            dead["on"] = True
            s.vol["status"] = "mounted"
            s.save_vol()
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(700, go)
        for k in range(30):
            s.at(901 + 300 * k)
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertLessEqual(s.ops().count("export"), 9, s.ops())
        self.assertFalse(s.ds().get("pitr_export_inconsistent"), s.ds())

    def test_dead_mount_with_failing_promote_is_bounded(self):
        s = self.sim
        orig = s.command
        dead = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "flush":
                s.calls.append(("flush", c))
                return 6, {"ok": False, "reason": "not_mounted"}
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "promote":
                s.calls.append(("promote", c))
                return 1, {"ok": False, "error": "promote failed"}
            if dead["on"] and c[0] == "fake-grailctl" and c[1] == "status":
                s.calls.append(("status", c))
                return 0, {"r2_ok": True, "r2_owner": s.owner, "r2_epoch": s.r2_epoch, "mounted": False}
            return orig(cmd, env, timeout)
        s.command = command

        def go():
            dead["on"] = True
            s.vol["status"] = "mounted"
            s.save_vol()
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(700, go)
        for k in range(30):
            s.at(901 + 300 * k)
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        promotes = s.ops().count("promote")
        self.assertGreaterEqual(promotes, 2, s.ops())
        self.assertLessEqual(promotes, 6, s.ops())

    def test_restart_discovers_missing_first_snapshot(self):
        s = self.sim
        s.legacy_unmounted()
        s.vol.pop("pitr_last_snapshot_ts", None)
        s.vol.pop("pitr_head_txg", None)
        s.snapshot = {}
        s.snapshots = []
        s.save_vol()
        s.at(5000)
        s.at(5601)
        s.at(6000)
        s.run()
        self.assertEqual(s.snapshot, s.live)

    # ---- backlog dead-mount variants (brief 01) ----
    def backlog_setup(self, s, variant, transient=False):
        """Unmounted dataset with a pending snapshot discovered from flushed_at."""
        s.legacy_unmounted()
        orig = s.command
        dead = {"on": False}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if dead["on"] and variant == "promote" and c[0] == "fake-grailctl" and c[1] == "promote":
                s.calls.append(("promote", c))
                if transient == "s3":
                    return 5, {"ok": False, "reason": "s3_error"}
                if transient:
                    return 5, {"ok": False, "reason": "owner_check_failed"}
                return 1, {"ok": False, "error": "promote failed"}
            if dead["on"] and variant == "export" and len(c) > 1 and c[1] == str(s.migrate):
                s.calls.append(("export", c))
                # A failed export drops the mount again, so every retry is a cold recovery.
                s.vol["status"] = "unmounted"
                s.save_vol()
                if transient == "timeout":
                    return 5, {"ok": False, "error": "flush_barrier_failed_rc=5:flush_timeout"}
                if transient:
                    return 7, {"ok": False, "error": "admission_control_rc7"}
                return 2, {"ok": False, "error": "shadow_guard_blocked:target=/x resolves to fstype=ext4"}
            if dead["on"] and variant == "unmounted_after_export":
                rc, out = orig(cmd, env, timeout)
                if len(c) > 1 and c[1] == str(s.migrate) and rc == 0:
                    s.vol["status"] = "unmounted"
                    s.save_vol()
                return rc, out
            return orig(cmd, env, timeout)
        s.command = command
        s.at(5000, lambda: dead.update(on=True))
        for k in range(30):
            s.at(5601 + 2000 * k)
        return dead

    def test_backlog_failing_promote_is_bounded(self):
        s = self.sim
        self.backlog_setup(s, "promote")
        s.run()
        promotes = s.ops().count("promote")
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(promotes, 5, s.ops())

    def test_backlog_failing_export_is_bounded(self):
        s = self.sim
        self.backlog_setup(s, "export")
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_export_synced_but_unmounted_is_bounded(self):
        s = self.sim
        self.backlog_setup(s, "unmounted_after_export")
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_transient_promote_is_not_counted(self):
        s = self.sim
        self.backlog_setup(s, "promote", transient=True)
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertGreater(s.ops().count("promote"), 6, s.ops())

    def test_backlog_admission_deferral_is_not_counted(self):
        s = self.sim
        self.backlog_setup(s, "export", transient=True)
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertGreater(s.ops().count("export"), 6, s.ops())

    def test_backlog_budget_halt_is_not_counted(self):
        s = self.sim
        self.backlog_setup(s, "promote")
        s.budget = False
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertEqual(s.ops().count("promote"), 0, s.ops())

    def test_backlog_counter_survives_restart_and_clears_on_success(self):
        s = self.sim
        dead = self.backlog_setup(s, "promote")
        s.actions = s.actions[:4]  # a few failed cold recoveries, then stop
        s.run()
        tries = s.ds().get("pitr_rc6_retries")
        self.assertTrue(tries and tries < 5, s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        # Restart the daemon: the persisted counter keeps growing and pauses at 5.
        for k in range(30):
            s.at(20000 + 2000 * k)
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_counter_cleared_after_successful_snapshot(self):
        s = self.sim
        dead = self.backlog_setup(s, "promote")
        s.actions = s.actions[:4]
        s.run()
        self.assertTrue(s.ds().get("pitr_rc6_retries"), s.ds())
        dead["on"] = False
        for k in range(4):
            s.at(20000 + 2000 * k)
        s.run()
        self.assertEqual(s.snapshot, s.live)
        self.assertNotIn("pitr_pending", s.ds())
        self.assertNotIn("pitr_rc6_retries", s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())

    def dirty_each_cycle(self, s):
        # Keep the source dirty so cold recovery runs through the regular sync path.
        for i, (when, fn) in enumerate(s.actions):
            def change(i=i, fn=fn):
                if fn:
                    fn()
                s.write("dirty.txt", f"v{i}")
            s.actions[i] = (when, change)

    def test_backlog_dirty_source_failing_promote_is_bounded(self):
        s = self.sim
        self.backlog_setup(s, "promote")
        self.dirty_each_cycle(s)
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_s3_error_promote_is_not_counted(self):
        s = self.sim
        self.backlog_setup(s, "promote", transient="s3")
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertGreater(s.ops().count("promote"), 6, s.ops())

    def test_backlog_flush_timeout_export_is_not_counted(self):
        s = self.sim
        self.backlog_setup(s, "export", transient="timeout")
        s.run()
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertGreater(s.ops().count("export"), 6, s.ops())

    def cas_timeout_setup(self, s, recover_after=None, dirty=False):
        """Backlog whose cold promote hits an S3 timeout inside the owner CAS.

        grailctl wraps that S3EpochError as rc=5 reason=epoch_promote_failed and
        keeps the timeout text only in "error", exactly as lib/grailctl_cli.py does.
        """
        s.legacy_unmounted()
        orig = s.command
        outage = {"on": False, "failures": 0}

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if outage["on"] and c[0] == "fake-grailctl" and c[1] == "promote":
                if recover_after is None or outage["failures"] < recover_after:
                    outage["failures"] += 1
                    s.calls.append(("promote", c))
                    return 5, {
                        "ok": False,
                        "error": "S3 network/timeout error on PUT /bucket/owner.json: timed out",
                        "exit_code": 5,
                        "reason": "epoch_promote_failed",
                    }
            return orig(cmd, env, timeout)
        s.command = command
        s.at(5000, lambda: outage.update(on=True))
        for k in range(30):
            s.at(5601 + 2000 * k, (lambda i=k: s.write("dirty.txt", f"v{i}")) if dirty else None)
        return outage

    def test_backlog_cas_timeout_promote_is_not_counted(self):
        s = self.sim
        self.cas_timeout_setup(s)
        s.run()
        self.assertGreater(s.ops().count("promote"), 6, s.ops())
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())

    def test_backlog_long_cas_timeout_outage_recovers_without_pause(self):
        s = self.sim
        # Storage is down for 12 promote attempts, then comes back.
        self.cas_timeout_setup(s, recover_after=12)
        s.run()
        self.assertGreaterEqual(s.ops().count("promote"), 12, s.ops())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertEqual(s.snapshot, s.live)
        self.assertNotIn("pitr_pending", s.ds())
        self.assertNotIn("pitr_rc6_retries", s.ds())

    def test_backlog_dirty_source_long_cas_timeout_outage_recovers(self):
        s = self.sim
        self.cas_timeout_setup(s, recover_after=12, dirty=True)
        s.run()
        self.assertGreaterEqual(s.ops().count("promote"), 12, s.ops())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertEqual(s.snapshot, s.live)

    def promote_failure_setup(self, s, rc, payload):
        s.legacy_unmounted()
        orig = s.command

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if c[0] == "fake-grailctl" and c[1] == "promote":
                s.calls.append(("promote", c))
                return rc, dict(payload)
            return orig(cmd, env, timeout)
        s.command = command
        for k in range(30):
            s.at(5601 + 2000 * k)

    def test_backlog_wrapped_epoch_promote_failed_rc3_is_still_counted(self):
        s = self.sim
        self.promote_failure_setup(s, 3, {"ok": False, "reason": "epoch_promote_failed",
                                          "error": "S3 access denied (HTTP 403) writing owner record"})
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_wrapped_epoch_promote_failed_rc4_still_pauses_epoch_guard(self):
        s = self.sim
        self.promote_failure_setup(s, 4, {"ok": False, "reason": "epoch_promote_failed",
                                          "error": "Concurrent promote conflict (HTTP 412)"})
        s.run()
        self.assertTrue(str(s.ds().get("paused_reason")).startswith("epoch_moved_during_promote"), s.ds())
        self.assertEqual(s.ops().count("promote"), 1, s.ops())

    def event_names(self, s):
        if not s.events.exists():
            return []
        return [json.loads(l).get("event") for l in s.events.read_text().splitlines() if l.strip()]

    def sequence_setup(self, s, kinds):
        """Backlog whose cold promote fails with the given kinds, one per attempt."""
        s.legacy_unmounted()
        orig = s.command
        seq = list(kinds)
        payloads = {
            "dead": (1, {"ok": False, "error": "promote failed"}),
            "cas_timeout": (5, {"ok": False, "reason": "epoch_promote_failed", "exit_code": 5,
                                "transient": True,
                                "error": "S3 network/timeout error on PUT /bucket/owner.json: timed out"}),
            "ring_outage": (6, {"ok": False, "reason": "pitr_ring_fence_failed", "exit_code": 6,
                                "transient": True,
                                "error": "PITR ring fence failed before ownership change: S3 network/timeout error"}),
        }

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if seq and c[0] == "fake-grailctl" and c[1] == "promote":
                rc, payload = payloads[seq.pop(0)]
                s.calls.append(("promote", c))
                return rc, dict(payload)
            return orig(cmd, env, timeout)
        s.command = command
        for k in range(30):
            s.at(5601 + 2000 * k)
        return seq

    def test_backlog_mixed_counted_and_transient_failures_pause_on_fifth_counted(self):
        s = self.sim
        # Four counted failures, three transient storage failures, then counted failures.
        seq = self.sequence_setup(s, ["dead"] * 4 + ["cas_timeout", "ring_outage", "cas_timeout"] + ["dead"] * 5)
        # Stop right after the transient failures: the counter must still be 4.
        s.actions = s.actions[:7]
        s.run()
        self.assertEqual(s.ds().get("pitr_rc6_retries"), 4, s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        # Continue: the fifth counted failure pauses the dataset.
        for k in range(30):
            s.at(30000 + 2000 * k)
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 8, s.ops())
        self.assertEqual(len(seq), 4, seq)

    def test_backlog_transient_storage_promote_logs_transient_retry(self):
        s = self.sim
        self.cas_timeout_setup(s, recover_after=3)
        s.run()
        names = self.event_names(s)
        self.assertEqual(names.count("promote_transient_retry"), 3, names)
        self.assertNotIn("promote_failed", names)

    def test_backlog_ring_fence_storage_outage_is_not_counted_and_recovers(self):
        s = self.sim
        seq = self.sequence_setup(s, ["ring_outage"] * 12)
        s.run()
        self.assertEqual(seq, [], seq)
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertEqual(s.snapshot, s.live)
        self.assertNotIn("pitr_pending", s.ds())

    def test_backlog_ring_fence_failure_without_marker_is_still_bounded(self):
        s = self.sim
        self.promote_failure_setup(s, 6, {"ok": False, "reason": "pitr_ring_fence_failed", "exit_code": 6,
                                          "error": "PITR ring fence refused: ring belongs to another active handover"})
        s.run()
        self.assertEqual(s.ds().get("paused_reason"), "not_mounted_rc6_retry_exhausted", s.ds())
        self.assertEqual(s.ops().count("promote"), 5, s.ops())

    def test_backlog_mount_storage_outage_marker_is_not_counted(self):
        s = self.sim
        self.promote_failure_setup(s, 6, {"ok": False, "reason": "mount_failed", "exit_code": 6,
                                          "transient": True, "error": "mount failed"})
        s.run()
        self.assertFalse(s.ds().get("pitr_rc6_retries"), s.ds())
        self.assertFalse(s.ds().get("paused_reason"), s.ds())
        self.assertGreater(s.ops().count("promote"), 6, s.ops())

    def test_backlog_permanent_wrapped_storage_failure_backs_off_and_is_visible(self):
        s = self.sim
        # A corrupt owner record read back inside the CAS is rc=5 epoch_promote_failed too.
        self.promote_failure_setup(s, 5, {"ok": False, "reason": "epoch_promote_failed", "exit_code": 5,
                                          "transient": True,
                                          "error": "Corrupted owner record JSON for 'test-dataset': x"})
        s.run()
        ds = s.ds()
        self.assertFalse(ds.get("paused_reason"), ds)
        # Not paused, but retried with exponential backoff (capped) and counted in
        # "failures", which the healthcheck reports as repeated_failures from 3.
        self.assertGreaterEqual(int(ds.get("failures") or 0), 3, ds)
        self.assertGreater(float(ds.get("next_retry_ts") or 0), float(ds.get("last_attempt_ts") or 0), ds)
        self.assertLessEqual(float(ds["next_retry_ts"]) - float(ds["last_attempt_ts"]), 1800, ds)

class FollowupFindingTests(unittest.TestCase):
    def setUp(self):
        self.sim = Sim()
        self.addCleanup(self.sim.close)

    def test_resume_with_unchanged_source_completes_pending_snapshot(self):
        s = self.sim
        s.legacy_unmounted()

        def resume():
            (s.statep.parent / "resume-requests.json").write_text(json.dumps([DS]))
        s.at(5000, resume)
        s.at(5601)
        s.at(6000)
        s.run()
        self.assertEqual(s.snapshot, s.live)
        self.assertNotIn("resume_accept_epoch", s.ds())

    def test_resume_does_not_adopt_epoch_for_foreign_owner(self):
        s = self.sim
        s.legacy_unmounted()
        s.owner = "standby"
        s.r2_epoch = 10

        def resume():
            (s.statep.parent / "resume-requests.json").write_text(json.dumps([DS]))
        s.at(5000, resume)
        s.at(5601)
        s.run()
        self.assertNotIn("promote", s.ops())
        self.assertNotIn("flush", s.ops())
        self.assertEqual(len(s.snapshots), 1)

    def test_context_read_failure_after_first_export_keeps_pending(self):
        s = self.sim
        s.fail_snapshot = True
        orig = Path.read_text
        st = {"armed": False}

        def rt(p, *a, **k):
            if st["armed"] and str(p) == str(s.vp):
                raise OSError(2, "transient")
            return orig(p, *a, **k)
        Path.read_text = rt
        self.addCleanup(setattr, Path, "read_text", orig)
        s.at(0, lambda: st.update(armed=True))
        s.at(20, lambda: st.update(armed=False))
        s.at(300)
        s.run()
        self.assertIn("pitr_pending", s.ds())
        s.fail_snapshot = False
        s.at(5000)
        s.at(6000)
        s.run()
        self.assertEqual(len(s.snapshots), 1)
        self.assertNotIn("pitr_pending", s.ds())

    def test_list_form_dataset_config_still_completes_deferred_snapshot(self):
        s = self.sim
        cfg = json.loads(s.config.read_text())
        row = dict(cfg["datasets"][DS])
        row["id"] = DS
        cfg["datasets"] = [row]
        s.config.write_text(json.dumps(cfg))
        s.idle_override = 310
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        s.at(611)
        s.run()
        self.assertEqual(s.snapshot, s.live)

    def test_unknown_baseline_is_not_cleared_by_older_snapshot(self):
        s = self.sim
        orig = Path.read_text
        st = {"armed": False}

        def rt(p, *a, **k):
            if st["armed"] and str(p) == str(s.vp):
                raise OSError(2, "transient")
            return orig(p, *a, **k)
        Path.read_text = rt
        self.addCleanup(setattr, Path, "read_text", orig)
        s.at(0)
        s.at(300)
        s.at(320, lambda: self.assertEqual(len(s.snapshots), 1))
        s.at(330, lambda: setattr(s, "fail_snapshot", True))
        s.at(900, lambda: (st.update(armed=True), s.write("image.png", "second")))
        s.at(950, lambda: st.update(armed=False))
        s.at(1000)
        s.run()
        marker = s.ds().get("pitr_pending")
        self.assertTrue(marker and marker.get("baseline_unknown"), s.ds())
        s.fail_snapshot = False
        s.at(5000)
        s.at(6000)
        s.run()
        self.assertEqual(s.snapshot.get("image.png"), "second")
        self.assertNotIn("pitr_pending", s.ds())

    def test_malformed_registry_and_config_do_not_crash(self):
        s = self.sim
        s.at(0)
        s.at(80, lambda: s.write("image.png", "img"))
        s.at(300)
        saved = {}

        def corrupt_registry():
            saved["vol"] = s.vp.read_text()
            s.vp.write_text("null")
        def corrupt_config():
            saved["cfg"] = s.config.read_text()
            s.config.write_text("[]")
        def restore():
            s.vp.write_text(saved["vol"])
            s.config.write_text(saved["cfg"])
        s.at(900, corrupt_registry)
        s.at(950)
        s.at(1000, corrupt_config)
        s.at(1050)
        s.at(1100, restore)
        s.at(5000)
        s.at(6000)
        s.run()
        self.assertTrue(s.events.exists())

    def test_boolean_snapshot_timestamp_keeps_pending(self):
        s = self.sim
        s.at(0)
        s.at(300)
        def mark():
            st = json.loads(s.statep.read_text())
            st["datasets"].setdefault(DS, {})["pitr_pending"] = {"since": True, "snapshot_before": True, "baseline_unknown": True}
            s.statep.write_text(json.dumps(st))
        s.at(400, mark)
        s.at(450)
        s.run()
        self.assertTrue(s.events.exists())

if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--daemon",default=DAEMON)
    ap.add_argument("--grailctl",default=GRAILCTL)
    args,rest=ap.parse_known_args()
    DAEMON=str(Path(args.daemon).resolve())
    GRAILCTL=str(Path(args.grailctl).resolve())
    unittest.main(argv=[sys.argv[0]]+rest,verbosity=2)
