#!/usr/bin/env python3
"""Exercise the actual controller CAS, lock and watchdog paths without FUSE or S3."""
import importlib.machinery
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest import mock


def script(name):
    loader = importlib.machinery.SourceFileLoader(name, str(Path(__file__).resolve().parents[1] / "bin" / name))
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader(name, loader))
    loader.exec_module(module)
    return module


ctl = script("grailctl")
bot = script("bot-ws")
ws = ctl.lib
usage = ctl.r2_usage


class Objects:
    """Conditional object writes with a single interleaving before a PUT."""
    def __init__(self):
        self.data = {}
        self.calls = []
        self.before_put = None

    def request(self, method, key, body=b"", extra_headers=None):
        self.calls.append((method, key))
        if method == "GET":
            return self.data.get(key, (404, None, b""))
        if method == "DELETE":
            self.data.pop(key, None)
            return 204, None, b""
        assert method == "PUT"
        if self.before_put:
            hook, self.before_put = self.before_put, None
            hook()
        headers = extra_headers or {}
        if key in self.data:
            if headers.get("If-Match") != self.data[key][1]:
                return 412, None, b""
        elif "If-Match" in headers:
            return 412, None, b""
        tag = f'"{len(self.calls)}"'
        self.data[key] = (200, tag, body)
        return 200, tag, b""


class ControllerFixture(unittest.TestCase):
    def setUp(self):
        self.root = self.enterContext(tempfile.TemporaryDirectory())
        self.cfg = dict(registry_dir=self.root, runtime_dir=self.root, mount_root=self.root,
                        host_id="a", password="test-password", zerofs_bin=sys.executable,
                        bot_ws_bin="bot-ws", guard_mode="rootless", s3_endpoint="https://example.test",
                        bucket="bucket", prefix="base", s3_url="s3://bucket/base", region="auto",
                        access_key="ak", secret_key="sk", master_key="test-master-key",
                        _monitor_config={"known": True})
        self.path = Path(ctl._state_path(self.cfg, "vol"))
        self.backend = ws.storage_identity(self.cfg)
        self.objects = Objects()
        self.store = ctl.s3_epoch.EpochStore(self.objects, "base")
        self.owner_key = self.store.owner_key("vol")
        self.store.promote_epoch("vol", "a")
        self.objects.calls.clear()
        self.patch(ctl, "_dataset_client", return_value=self.objects)
        self.patch(ctl, "_prepare_promote", return_value=(True, None))
        self.patch(ctl.shutil, "which", return_value="fusermount3")
        exists = os.path.exists
        self.patch(os.path, "exists", side_effect=lambda p: p == "/dev/fuse" or exists(p))
        self.patch(ws, "save_password_session")
        self.real_mount = ctl._mount_internal
        self.mount = self.patch(ctl, "_mount_internal", return_value={"pid": 42, "mount_id": 7})
        self.emit = self.patch(ctl, "_emit")
        self.args = ctl.build_parser().parse_args(["promote", "--dataset", "vol"])

    def patch(self, obj, name, **kw):
        return self.enterContext(mock.patch.object(obj, name, **kw))

    def write(self, name, record):
        ws.write_json_atomic(self.path.with_name(name), record)

    def ring(self):
        return ctl._make_pitr_store(self.cfg, "vol")


class Controller(ControllerFixture):
    def test_off_hot_path_only_reads_and_replaces_owner(self):
        self.store.promote_epoch("vol", "a", extra_fields={"pitr_ring": False})
        self.objects.calls.clear()
        with mock.patch.object(ctl, "_pitr_available", side_effect=AssertionError):
            self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": "false"}), 0)
        self.assertEqual(self.objects.calls, [("GET", self.owner_key), ("PUT", self.owner_key)])
        self.assertIsNone(self.mount.call_args.kwargs["pre_spawn_hook"])
        self.assertFalse(list(self.path.parent.glob("pitr-*")))

    def write_pitr_history(self):
        self.write("pitr-health.json", {"ok": True, "backend": self.backend})
        self.write("pitr-intent.json", self.backend)
        self.write("pitr-storage.json", self.backend)
        self.write("pitr-reset-gen.json", {"generation": 1})
        self.write("pitr-migration.json", dict(generation=1, backend=self.backend, verified=True))

    def test_off_promote_ignores_diagnostics_and_verified_migration(self):
        self.write_pitr_history()
        self.store.promote_epoch("vol", "a", extra_fields={"pitr_ring": "false"})
        self.objects.calls.clear()
        store = self.patch(ctl, "_make_pitr_store", side_effect=AssertionError)
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": False}), 0)
        store.assert_not_called()
        self.assertEqual(self.objects.calls, [("GET", self.owner_key), ("PUT", self.owner_key)])
        self.assertIsNone(self.mount.call_args.kwargs["pre_spawn_hook"])
        self.assertIs(self.store.get_owner("vol")[0]["pitr_ring"], False)

    def test_off_promote_honors_explicit_local_marker(self):
        self.write("pitr-enabled.json", {"dataset": "vol"})
        ps = self.ring()
        ps.fence_ring_after_handover(1)
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": False}), 0)
        self.assertEqual(ps.read_ring()[0]["owner_epoch"], 2)
        self.assertIs(self.store.get_owner("vol")[0]["pitr_ring"], True)

    def test_off_status_and_preflight_skip_pitr_health(self):
        self.write_pitr_history()
        self.cfg["budget"] = dict(class_a_warn=100, class_a_hard_limit=200)
        self.objects.check_bucket_access = mock.Mock(return_value=True)
        self.patch(ctl, "_preflight_password_ok", return_value=True)
        self.patch(ctl, "_sudo_nopass_available", return_value=False)
        check = self.patch(ctl, "_check_pitr_epochs", side_effect=AssertionError)
        for monitor in (dict(known=True), dict(known=False), dict(known=False, any_pitr=True)):
            self.cfg["_monitor_config"] = monitor
            for command in (ctl.cmd_status, ctl.cmd_preflight):
                with self.subTest(monitor=monitor, command=command.__name__):
                    self.objects.calls.clear()
                    self.assertEqual(command(self.args, self.cfg, {"pitr_enabled": False}), 0)
                    self.assertNotIn("pitr_health", self.emit.call_args.args[0])
                    self.assertEqual(self.objects.calls, [("GET", self.owner_key)])
        check.assert_not_called()
        self.cfg["_monitor_config"] = {"known": True}
        check.side_effect = None
        check.return_value = {"alert": False}
        for command in (ctl.cmd_status, ctl.cmd_preflight):
            self.assertEqual(command(self.args, self.cfg, {"pitr_enabled": True}), 0)
            self.assertEqual(self.emit.call_args.args[0]["pitr_health"], check.return_value)
        self.assertEqual(check.call_count, 2)

    def test_fence_retries_on_new_snapshot_then_precedes_owner_cas(self):
        ps = self.ring()
        src = Path(self.root, "src")
        src.mkdir()
        note = src / "note"
        note.write_text("baseline")
        ps.snapshot(str(src), expected_epoch=1)
        original, old_tag, _ = ps.read_ring()
        token = ps.prepare_ring_handover()["handover_id"]
        self.assertTrue(ps.recover_abandoned_handover(0)["recovered"])
        baseline = []

        def interleave():
            note.write_text("committed while fence was in flight")
            ps.snapshot(str(src), expected_epoch=1)
            baseline.extend(ps.read_ring()[0]["entries"])

        self.objects.before_put = interleave
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True}), 0)
        after, tag, warnings = ps.read_ring()
        self.assertFalse(warnings)
        self.assertNotEqual(tag, old_tag)
        self.assertGreater(len(baseline), len(original["entries"]))
        self.assertEqual(after["entries"], baseline)
        self.assertEqual(after["owner_epoch"], 2)
        self.assertFalse(ps.abort_ring_handover(token)["aborted"])
        writes = [key for op, key in self.objects.calls if op == "PUT"]
        self.assertEqual(writes[-2:], [ps.ring_key(), self.owner_key])
        with self.assertRaises(ctl.pitr_lib.EpochFencedError):
            ps.snapshot(str(src), expected_epoch=1)

        # A new host with no local marker must carry the fence across PITR-off.
        other = dict(self.cfg, registry_dir=str(Path(self.root, "other")), host_id="b")
        self.assertEqual(ctl.cmd_promote(self.args, other, {}), 0)
        ring = ps.read_ring()[0]
        self.assertEqual(ring["owner_epoch"], 3)
        self.assertEqual(ring["entries"], baseline)

    def test_delayed_fence_cannot_resume_owner_transfer(self):
        clock = self.patch(ctl, "time", wraps=ctl.time)
        clock.monotonic.return_value = 10
        self.objects.before_put = lambda: setattr(clock.monotonic, "return_value", 41)
        with self.assertRaises(ctl.GrailError) as caught:
            ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True})
        self.assertEqual(caught.exception.reason, "pitr_handover_expired")
        self.assertNotIn(("PUT", self.owner_key), self.objects.calls)
        self.mount.assert_not_called()
        self.assertEqual(self.ring().read_ring()[0]["owner_epoch"], 2)
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True}), 0)

    def test_only_explicit_check_confirms_reset_and_repair(self):
        ds = {"pitr_enabled": True}
        self.ring().fence_ring_after_handover(2)
        self.write("pitr-reset-gen.json", {"generation": 1})
        self.write("pitr-storage.json", self.backend)
        self.write("pitr-migration.json", dict(generation=1, backend=self.backend, verified=False))
        health = ctl._check_pitr_epochs(self.cfg, "vol")
        self.assertEqual(health["reason"], "ring_epoch_ahead")
        with self.assertRaises(ws.StorageBindingError):
            ctl.cmd_promote(self.args, self.cfg, ds)
        self.patch(ctl, "_resolve_config", return_value=(self.cfg, ds))
        args = ctl.build_parser().parse_args(["pitr-check", "--dataset", "vol", "--confirm", "2", "--interval", "0"])
        self.assertEqual(ctl.cmd_pitr_check(args, self.cfg, ds), 8)
        with self.assertRaises(ws.StorageBindingError):
            ctl.cmd_promote(self.args, self.cfg, {})
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, ds), 0)
        self.assertTrue(ws.read_json_safe(self.path.with_name("pitr-migration.json"))["verified"])

    def test_committed_return_survives_interrupted_retry(self):
        state = dict(self.backend, workspace="vol", host_id="a", epoch=1, generation=1,
                     status="fenced", desired_mounted=False, srv_pid=99999999, srv_starttime=1)
        self.write("state.json", state)
        away, _ = self.store.promote_epoch("vol", "b")
        token = ctl._record_promotion_transition(self.path, state, away, self.cfg, 3)
        back, _ = self.store.promote_epoch("vol", "a", promote_id=token)
        for _ in range(2):
            ctl._record_promotion_transition(self.path, state, back, self.cfg, 4)
        self.assertFalse(ws.promotion_predecessor(self.path, state, back))
        self.assertFalse(ctl._committed_local_promotion(self.path, self.cfg, state, dict(back, promote_id="other")))
        self.patch(ctl, "_resolve_config", return_value=(self.cfg, {}))
        self.patch(ctl, "_check_admission_and_budget")
        args = ctl.build_parser().parse_args(["reconcile", "--dataset", "vol", "--autostart"])
        self.assertEqual(ctl.cmd_reconcile(args, self.cfg, {}), 0)
        self.assertEqual(self.mount.call_args.kwargs["epoch"], 3)
        self.assertNotIn("srv_pid", ws.read_json_safe(self.path))

    def test_mismatch_before_any_remote_access_in_both_modes(self):
        self.write("pitr-storage.json", dict(self.backend, s3_prefix="elsewhere"))
        for enabled in (False, True):
            for command in (ctl.cmd_promote, ctl.cmd_flush):
                with self.subTest(enabled=enabled, command=command), self.assertRaises(ws.StorageBindingError):
                    command(self.args, self.cfg, {"pitr_enabled": enabled})
        self.assertFalse(self.objects.calls)
        self.mount.assert_not_called()

    def test_history_stall_and_failed_precheck_still_supervise(self):
        ds = {"pitr_enabled": True}
        state = dict(self.backend, workspace="vol", host_id="a", epoch=1, status="mounted",
                     mnt="/fake", srv_pid=42, srv_starttime=7)
        self.write("state.json", state)
        self.patch(ctl, "_resolve_config", return_value=(self.cfg, ds))
        self.patch(ws, "pid_matches", side_effect=lambda pid, start: pid == 42)
        self.patch(ws, "is_fuse_mounted", return_value=True)
        spawn = self.patch(ctl, "_spawn_watchdog", return_value=(99, 1))
        stop = self.patch(ws, "stop_local_instance")
        recover = self.patch(ctl, "_recover_pitr_handover_if_enabled")
        args = ctl.build_parser().parse_args(["reconcile", "--dataset", "vol", "--autostart"])
        with ws.history_lock(self.root, "vol"):
            self.assertNotEqual(ctl.cmd_reconcile(args, self.cfg, ds), 0)
            spawn.assert_called_once()
            self.store.promote_epoch("vol", "b")
            ctl.cmd_reconcile(args, self.cfg, ds)
        self.assertTrue(stop.call_args.kwargs["deposed"])
        self.assertEqual(ws.read_json_safe(self.path)["status"], "fenced")
        recover.assert_not_called()
        self.mount.assert_not_called()

    def test_lifecycle_contention_returns_six_without_dispatch(self):
        self.patch(ctl, "_resolve_config", return_value=(self.cfg, {}))
        self.patch(ctl, "_maybe_reexec_via_pp")
        acquire = ws.bounded_lock
        deadlines = []

        def immediate(path, *, timeout):
            deadlines.append(timeout)
            return acquire(path, timeout=0)

        with ws.workspace_lock(self.root, "vol", mode="fence"), mock.patch.object(ws, "bounded_lock", immediate):
            for command in ("promote", "flush", "unmount"):
                with mock.patch.object(sys, "argv", ["grailctl", command, "--dataset", "vol"]):
                    self.assertEqual(ctl.main(), 6)
                    self.assertEqual(self.emit.call_args.args[0]["reason"], "lock_timeout")
        self.assertEqual(deadlines, [60.0, 60.0] * 3)
        self.assertFalse(self.objects.calls)

    def test_unconfirmed_exit_preserves_predecessor(self):
        state = dict(self.backend, workspace="vol", host_id="a", epoch=1, generation=1,
                     srv_pid=42, srv_starttime=7, mount_id=13, mnt="/test", status="mounted")
        self.write("state.json", state)
        self.patch(ws, "get_mount_info", return_value={"mount_id": 13})
        self.patch(ws, "stop_local_instance", side_effect=ws.RetirementUnconfirmed("still attached"))
        with mock.patch.object(ctl, "_mount_internal", self.real_mount), self.assertRaises(ws.RetirementUnconfirmed):
            ctl.cmd_promote(self.args, self.cfg, {})
        current = ws.read_json_safe(self.path)
        for field in ("epoch", "srv_pid", "srv_starttime", "mount_id"):
            self.assertEqual(current[field], state[field])

    def test_history_busy_blocks_only_mutation(self):
        self.ring().fence_ring_after_handover(1)
        ds = {"pitr_enabled": True}
        self.patch(ctl, "_resolve_config", return_value=(self.cfg, ds))
        recover = self.patch(ctl, "_recover_pitr_handover_if_enabled")
        args = ctl.build_parser().parse_args(["reconcile", "--dataset", "vol", "--autostart"])
        with ws.history_lock(self.root, "vol"), mock.patch.object(ws, "bounded_lock", wraps=ws.bounded_lock) as locks:
            self.assertEqual(ctl.cmd_reconcile(args, self.cfg, ds), 6)
        self.assertEqual(self.emit.call_args.args[0]["reason"], "history_busy")
        self.assertEqual([c.kwargs["timeout"] for c in locks.call_args_list[:2]], [0, 0.35])
        recover.assert_not_called()
        self.mount.assert_not_called()

    def test_reset_requires_disconnect_and_verified_detach(self):
        self.write("state.json", dict(self.backend, mnt="/old/mount", mount_id=13))
        info = self.patch(ws, "get_mount_info", return_value={"mount_id": 13})
        self.patch(ws, "is_fuse_mounted", return_value=True)
        disconnected = self.patch(ws, "mount_disconnected", return_value=False)
        detach = self.patch(ws, "unmount_fuse", return_value=True)
        with self.assertRaises(ctl.GrailError) as blocked:
            ctl.cmd_pitr_reset_storage(self.args, self.cfg, {})
        self.assertEqual(blocked.exception.reason, "storage_reset_requires_unmount")
        detach.assert_not_called()
        disconnected.return_value = True
        with self.assertRaises(ctl.GrailError) as attached:
            ctl.cmd_pitr_reset_storage(self.args, self.cfg, {})
        self.assertEqual(attached.exception.reason, "stale_mount_cleanup_failed")
        self.assertTrue(info.call_args.kwargs["strict"])
        self.assertTrue(self.path.exists())
        self.assertFalse(self.path.with_name("pitr-migration.json").exists())

    def test_watchdog_rejects_changed_backend_before_remount(self):
        state = dict(self.backend, workspace="vol", cfg_path="/unused", sock_9p="/unused")
        self.write("pitr-storage.json", dict(self.backend, s3_prefix="other"))
        with self.assertRaises(ws.StorageBindingError):
            bot._remount_pitr_ready(str(self.path), state, self.store)
        self.assertFalse(self.objects.calls)

    def test_controller_lock_and_write_boundaries(self):
        import ast
        guarded = {"start_zerofs_pair", "remount_zerofs_fuse", "verify_zerofs_password_ro", "zerofs_flush"}
        sources = [(ctl.__name__, Path(ctl.__file__)), (bot.__name__, Path(bot.__file__))]
        # bin/grailctl is a thin launcher; the coordinator implementation is lib/grailctl_cli.py.
        impl = Path(ctl.__file__).resolve().parents[1] / "lib" / "grailctl_cli.py"
        if impl.is_file():
            sources.append(("grailctl_cli", impl))
        for module_name, source in sources:
            for call in ast.walk(ast.parse(source.read_text())):
                if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Attribute):
                    continue
                where = f"{module_name} line {call.lineno}"
                name = call.func.attr
                keywords = {kw.arg for kw in call.keywords}
                self.assertNotIn(name, {"flock", "lockf", "acquire"}, where)
                if name in {"bounded_lock", "bounded_mutex"}:
                    self.assertIn("timeout", keywords, where)
                if name in guarded:
                    self.assertIn("binding", keywords, where)
                if module_name != bot.__name__ and name == "S3Client":
                    self.assertIn("write_binding", keywords, where)

    def test_otrace_reader_retries_contention_without_losing_lines(self):
        pending, lock = {}, threading.Lock()
        mutex = ws.bounded_mutex
        self.patch(ws, "bounded_mutex", side_effect=[
            ws.LockTimeout("busy"), OSError("interrupted"),
            mutex(lock, timeout=0.25), mutex(lock, timeout=0.25),
        ])
        self.patch(usage, "current_month", side_effect=["2026-09", "2026-10"])

        def trace(*args, stdout, **kwargs):
            os.write(stdout, b"list | segments/01\nlist | segments/02\n")
            return mock.Mock()

        with mock.patch.object(bot.subprocess, "Popen", trace):
            _, reader = bot._start_otrace_meter("zerofs", "cfg", lock, pending, threading.Event())
            reader.join(2)
            self.assertFalse(reader.is_alive())
        self.assertEqual(pending, {m: {"class_a": 1, "list": 1} for m in ("2026-09", "2026-10")})

    def test_otrace_flush_keeps_only_uncommitted_months_without_relocking(self):
        pending, lock = {}, threading.Lock()
        for month in ("2026-09", "2026-10", "2026-11"):
            bot._record_pending_otrace_op(lock, pending, "class_a", "list", 1, month)
        record = self.patch(usage, "record_ops", side_effect=[None, OSError("ledger busy"), None, None])
        with mock.patch.object(ws, "bounded_mutex", side_effect=[
            ws.bounded_mutex(lock, timeout=0.25), ws.LockTimeout("requeue busy"),
        ]):
            with self.assertRaisesRegex(OSError, "ledger busy"):
                bot._flush_pending_otrace_ops(self.root, "vol", lock, pending)
        self.assertEqual(pending, {m: {"class_a": 1, "list": 1} for m in ("2026-10", "2026-11")})
        bot._record_pending_otrace_op(lock, pending, "class_a", "put", 2, "2026-10")
        self.assertEqual(bot._flush_pending_otrace_ops(self.root, "vol", lock, pending),
                         {"class_a": 4, "list": 2, "put": 2})
        self.assertEqual([c.kwargs["month"] for c in record.call_args_list],
                         ["2026-09", "2026-10", "2026-10", "2026-11"])
        self.assertFalse(pending)

    def test_stock_watchdog_charges_duplicates_and_unrelated_prefixes(self):
        self.patch(usage, "current_month", return_value="2026-09")
        log = Path(self.root, "server.log")
        log.touch()
        pid = os.getpid()
        state = dict(self.backend, workspace="vol", state_dir=self.root, status="mounted",
                     epoch=1, srv_log=str(log), srv_pid=pid, s3_url="s3://bucket/base/vol",
                     watchdog_pid=pid, watchdog_starttime=ws.read_proc_starttime(pid))
        self.write("state.json", state)
        month = usage.record_startup_overhead(self.root, "vol", is_first_init=True)["month"]
        self.patch(ws, "DEFAULT_ZEROFS_BIN", new=sys.executable)
        sweep = bot._startup_sweep(state, month)
        self.assertIsNotNone(sweep)
        self.assertIsNone(bot._startup_sweep(state, None))
        self.assertIsNone(bot._startup_sweep(dict(state, epoch=2), month))
        lines = ["base/vol/segments/01", "segments/01", "other/vol/segments/02",
                 "base/vol/segments/ff", "segments/03"]
        pending, lock = {}, threading.Lock()

        def trace(*args, stdout, **kwargs):
            os.write(stdout, "".join(f"list | {key}\n" for key in lines).encode())
            return mock.Mock()

        argv = ["bot-ws", "_watchdog", str(self.path), "--startup-sweep-month", month]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(bot.subprocess, "Popen", trace):
            _, reader = bot._start_otrace_meter("zerofs", "cfg", lock, pending, threading.Event(), sweep)
            reader.join(2)
            self.assertFalse(reader.is_alive())
        self.assertEqual(bot._flush_pending_otrace_ops(self.root, "vol", lock, pending), {"list": 3, "class_a": 3})
        self.assertEqual(usage.get_month_usage(self.root, "vol")["dataset"]["list"], 269)


if __name__ == "__main__":
    unittest.main()
