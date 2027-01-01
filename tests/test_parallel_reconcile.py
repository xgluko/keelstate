#!/usr/bin/env python3
"""Bounded parallel restart preserves per-dataset ownership checks and output order."""
from contextlib import ExitStack
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
loader = SourceFileLoader("grailctl_parallel", str(ROOT / "bin/grailctl"))
ctl = module_from_spec(spec_from_loader(loader.name, loader))
loader.exec_module(ctl)
ws = ctl.lib


class ParallelReconcileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.reg = self.root / "state"
        self.reg.mkdir(mode=0o700)
        self.ids = ["ds-1", "ds-2", "ds-3", "ds-4"]
        self.raw = dict(schema_version=1, host_id="host-a", registry_dir=str(self.reg),
                        runtime_dir=str(self.root / "rt"), mount_root=str(self.root / "mnt"),
                        r2=dict(endpoint="http://127.0.0.1:9", bucket="test-bucket", prefix="p",
                                region="us-east-1", allow_http=True),
                        datasets=[dict(id=d) for d in self.ids])
        self.config = self.root / "config.json"
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        env = {"PATH": os.environ.get("PATH", ""), "HOME": str(self.root),
               "AWS_ACCESS_KEY_ID": "test-access", "AWS_SECRET_ACCESS_KEY": "test-secret",
               "ZEROFS_PASSWORD": "test-password", "GRAIL_ALLOW_HTTP": "1"}
        self.stack.enter_context(mock.patch.dict(os.environ, env, clear=True))
        self.owners = {d: dict(owner="host-a", epoch=1, generation=1, dataset=d) for d in self.ids}
        for d in self.ids:
            p = self.reg / "workspaces" / d
            p.mkdir(parents=True, mode=0o700)
            (p / "state.json").write_text(json.dumps(dict(
                workspace=d, host_id="host-a", epoch=1, generation=1, status="mounted",
                desired_mounted=True, guard_mode="none", s3_endpoint="http://127.0.0.1:9",
                s3_bucket="test-bucket", s3_prefix="p", srv_pid=None)))
        store = mock.Mock()
        self.errors = set()

        def get_owner(d):
            if d in self.errors:
                raise ctl.s3_epoch.S3EpochError("storage unavailable")
            return dict(self.owners[d]), "etag"
        store.get_owner.side_effect = get_owner
        self.lock = threading.Lock()
        self.active = 0
        self.peak = 0
        self.mounted = []
        self.barrier = None

        def mount(cfg, d, **kw):
            with self.lock:
                self.active += 1
                self.peak = max(self.peak, self.active)
            try:
                if self.barrier is not None:
                    self.barrier.wait(timeout=5)
                time.sleep(.01)
                with self.lock:
                    self.mounted.append(d)
                return dict(mount_id=1, pid=100)
            finally:
                with self.lock:
                    self.active -= 1

        self.patch = lambda obj, name, **kw: self.stack.enter_context(mock.patch.object(obj, name, **kw))
        self.patch(ctl, "_make_epoch_store", return_value=store)
        self.patch(ctl, "_mount_internal", side_effect=mount)
        self.patch(ws, "read_mem_available_mib", return_value=64000)
        self.patch(ws, "stop_local_instance", return_value=None)
        self.emit = self.patch(ctl, "_emit")

    def run_reconcile(self, *extra):
        self.config.write_text(json.dumps(self.raw))
        args = ctl.build_parser().parse_args(
            ["reconcile", "--config", str(self.config), "--r2-config", "none", "--autostart", *extra])
        cfg, ds = ctl._resolve_config(args)
        return ctl.cmd_reconcile(args, cfg, ds)

    def result(self):
        return self.emit.call_args.args[0]

    def test_parallel_restart_is_bounded_and_preserves_refusals(self):
        self.owners["ds-2"]["owner"] = "host-b"
        self.errors.add("ds-3")
        self.barrier = threading.Barrier(2)
        with contextlib.redirect_stderr(io.StringIO()):
            rc = self.run_reconcile("--parallel", "2")
        self.assertNotEqual(rc, 0)
        out = self.result()
        self.assertEqual([a["dataset"] for a in out["actions"]], self.ids)
        self.assertEqual([a["action"] for a in out["actions"]],
                         ["restarted", "refused_autostart", "error", "restarted"])
        self.assertEqual(sorted(self.mounted), ["ds-1", "ds-4"])
        self.assertEqual(self.peak, 2)
        self.assertIsNone(getattr(ctl._reconcile_parallel, "admission", None))

    def test_default_overlaps_independent_restarts(self):
        self.patch(os, "sched_getaffinity", create=True, return_value=set(range(8)))
        self.patch(os, "cpu_count", return_value=8)
        self.barrier = threading.Barrier(2)
        self.assertEqual(self.run_reconcile(), 0)
        self.assertGreaterEqual(self.peak, 2)
        self.assertLessEqual(self.peak, 3)

    def test_explicit_sequential(self):
        self.assertEqual(self.run_reconcile("--parallel", "1"), 0)
        self.assertEqual(self.peak, 1)
        self.assertEqual(self.mounted, self.ids)

    def test_capacity_limit_keeps_sequential_order(self):
        self.raw["admission"] = {"max_mounts": 2}
        self.run_reconcile()
        self.assertEqual(self.peak, 1)
        self.assertEqual([a["dataset"] for a in self.result()["actions"]], self.ids)

    def test_selection_falls_back_for_overlapping_storage(self):
        self.config.write_text(json.dumps(self.raw))
        args = ctl.build_parser().parse_args(
            ["reconcile", "--config", str(self.config), "--r2-config", "none",
             "--autostart", "--parallel", "3"])
        self.assertEqual(ctl._reconcile_workers(args, str(self.reg), self.ids), (3, self.ids))
        public = self.root / "mnt"
        public.mkdir()
        (public / "ds-1").symlink_to(self.root / "rt" / "workspaces" / "ds-1" / "mnt" / "data")
        self.assertEqual(ctl._reconcile_workers(args, str(self.reg), self.ids), (3, self.ids))
        (public / "ds-2").symlink_to(self.root / "rt" / "workspaces" / "ds-1" / "mnt" / "data")
        self.assertEqual(ctl._reconcile_workers(args, str(self.reg), self.ids), (1, []))

    def test_thread_start_failure_runs_each_dataset_once(self):
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")):
            result = ctl._run_parallel_reconcile(self.ids, lambda d: d.upper(), 3)
        self.assertEqual(result, {d: d.upper() for d in self.ids})

    def test_pending_mounts_reserve_admission(self):
        self.config.write_text(json.dumps(self.raw))
        self.raw["admission"] = {"max_mounts": 1}
        self.config.write_text(json.dumps(self.raw))
        args = ctl.build_parser().parse_args(["reconcile", "--config", str(self.config), "--r2-config", "none"])
        cfg, _ = ctl._resolve_config(args, dataset_override="ds-1")
        admission = ctl._ParallelAdmission()
        admission.check(cfg, "ds-1")
        done = threading.Event()
        outcome = []

        def second():
            try:
                admission.check(cfg, "ds-2")
                outcome.append("admitted")
            except Exception as exc:
                outcome.append(exc)
            done.set()

        th = threading.Thread(target=second)
        th.start()
        try:
            self.assertFalse(done.wait(.1))
        finally:
            # The second worker can proceed only after the first releases its slot.
            admission.release("ds-1")
            th.join(5)
        self.assertEqual(outcome, ["admitted"])
        admission.release("ds-2")

    def test_interrupt_stops_scheduling_remaining_datasets(self):
        called = []

        def run(d):
            called.append(d)
            raise KeyboardInterrupt()

        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")):
            with self.assertRaises(KeyboardInterrupt):
                ctl._run_parallel_reconcile(self.ids, run, 3)
        self.assertEqual(called, ["ds-1"])
        self.assertIsNone(getattr(ctl._reconcile_parallel, "admission", None))

    def test_invalid_parallel_arguments(self):
        with self.assertRaises(ctl.GrailError):
            self.config.write_text(json.dumps(self.raw))
            args = ctl.build_parser().parse_args(
                ["reconcile", "--config", str(self.config), "--r2-config", "none"])
            args.parallel = 2
            cfg, ds = ctl._resolve_config(args)
            ctl.cmd_reconcile(args, cfg, ds)


if __name__ == "__main__":
    unittest.main()
