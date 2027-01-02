#!/usr/bin/env python3
"""Regression tests for the v0.1.2 follow-up audit: legacy handover baseline, restore
durability, directory fsync errors, private registry levels, child environment."""
import ast
import contextlib
import errno
import io
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_pitr_controller_port as base  # noqa: E402

ctl = base.ctl
ctl._pitr_available()
pl = ctl.pitr_lib
ws = ctl.lib


class ListingObjects(base.Objects):
    def request(self, method, key, body=b"", extra_headers=None, query=None):
        if query and query.get("list-type") == "2":
            items = "".join(
                f"<Contents><Key>{k}</Key><Size>{len(v[2])}</Size>"
                f"<LastModified>2020-01-01T00:00:00Z</LastModified></Contents>"
                for k, v in sorted(self.data.items()) if k.startswith(query["prefix"]))
            return 200, None, f"<ListBucketResult>{items}<IsTruncated>false</IsTruncated></ListBucketResult>".encode()
        return super().request(method, key, body, extra_headers)


class PitrFixture(unittest.TestCase):
    def setUp(self):
        self.objects = ListingObjects()
        self.store = ctl.s3_epoch.EpochStore(self.objects, "base")
        self.store.promote_epoch("vol", "a")
        self.enterContext(mock.patch.object(pl, "MIN_PRUNE_GRACE_SECS", 0.0))
        self.src = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ps = pl.PitrStore(s3=pl.MeteredS3(self.objects), base_prefix="base", dataset="vol",
                               master_key="k", host_id="a", epoch_store=self.store)

    def snap(self, text):
        (self.src / f"f{text}.txt").write_text(text * 50)
        (self.src / "sub").mkdir(exist_ok=True)
        (self.src / "sub" / f"g{text}").write_text(text)
        return self.ps.snapshot(str(self.src), full=True)["uberblock"]

    def put_baseline(self, entries, open_=True, corrupt=False):
        b = {"schema_version": 1, "dataset": "vol", "entries": entries, "head_txg": entries[-1]["txg"],
             "open": open_, "handover_id": "h1", "from_epoch": 1}
        b["sha256"] = pl.compute_canonical_sha256(b)
        if corrupt:
            b["head_txg"] = 999
        self.objects.data[self.ps.handover_baseline_key()] = (200, '"b1"', pl.canonical_json_bytes(b, omit_sha256=False))

    def drop_from_ring(self, keep):
        key = self.ps.ring_key()
        ring = json.loads(self.objects.data[key][2])
        ring["entries"] = [e for e in ring["entries"] if e["txg"] in keep]
        ring["sha256"] = pl.compute_canonical_sha256(ring)
        self.objects.data[key] = (200, '"r9"', pl.canonical_json_bytes(ring, omit_sha256=False))


class LegacyBaselinePrune(PitrFixture):
    def test_open_v011_baseline_protects_its_packs(self):
        ubs = [self.snap(t) for t in "123"]
        self.put_baseline(ubs)
        self.drop_from_ring({3})
        res = self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        for ub in ubs:
            self.assertIn(ub["cas_root"]["pack_key"], self.objects.data)
        self.assertEqual(res["deleted_packs"], [])

    def test_closed_baseline_does_not_pin_packs(self):
        ubs = [self.snap(t) for t in "123"]
        self.put_baseline(ubs, open_=False)
        self.drop_from_ring({3})
        res = self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        self.assertEqual(sorted(res["deleted_packs"]), sorted(u["cas_root"]["pack_key"] for u in ubs[:2]))

    def test_corrupt_baseline_aborts_sweep(self):
        ubs = [self.snap(t) for t in "12"]
        self.put_baseline(ubs, corrupt=True)
        self.drop_from_ring({2})
        with self.assertRaises(pl.GCAbortError):
            self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        self.assertIn(ubs[0]["cas_root"]["pack_key"], self.objects.data)


class RestoreDurability(PitrFixture):
    def _spy(self):
        synced = set()
        real = os.fsync
        def spy(fd):
            synced.add(os.path.realpath(f"/proc/self/fd/{fd}"))
            return real(fd)
        return synced, spy

    def test_extract_fsyncs_every_file_and_dir_before_publish(self):
        self.snap("1")
        out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "r"
        synced, spy = self._spy()
        seen_at_rename = {}
        real_rename = os.rename
        def rename(a, b):
            seen_at_rename[b] = set(synced)
            return real_rename(a, b)
        with mock.patch.object(pl.os, "fsync", spy), mock.patch.object(pl.os, "rename", rename):
            self.ps.restore("latest", to_dir=str(out))
        before = seen_at_rename[str(out)]
        staged_names = {os.path.basename(p) for p in before}
        self.assertTrue({"f1.txt", "g1", "sub"} <= staged_names, staged_names)
        self.assertIn(os.path.realpath(str(out.parent)), synced)   # rename itself persisted


class DirectoryFsync(unittest.TestCase):
    def test_eio_on_directory_fsync_is_reported(self):
        d = self.enterContext(tempfile.TemporaryDirectory())
        real = os.fsync
        def failing(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "I/O error")
            return real(fd)
        err = io.StringIO()
        with mock.patch.object(ws.os, "fsync", side_effect=failing) as spy, contextlib.redirect_stderr(err):
            ws.write_json_atomic(os.path.join(d, "x.json"), {"a": 1})
            self.assertEqual(spy.call_count, 2)
        self.assertIn("directory_fsync_failed", err.getvalue())
        self.assertEqual(json.loads(Path(d, "x.json").read_text()), {"a": 1})

    def test_unsupported_directory_fsync_is_tolerated(self):
        d = self.enterContext(tempfile.TemporaryDirectory())
        real = os.fsync
        def unsupported(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EINVAL, "not supported")
            return real(fd)
        with mock.patch.object(ws.os, "fsync", unsupported):
            ws.write_json_atomic(os.path.join(d, "x.json"), {"a": 1})
        self.assertEqual(json.loads(Path(d, "x.json").read_text()), {"a": 1})


class RegistryPermissions(unittest.TestCase):
    def test_new_registry_levels_are_private_under_umask_022(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        os.chmod(root, 0o755)
        leaf = os.path.join(root, "grail-state-1", "host")
        old = os.umask(0o022)
        try:
            ws.ensure_registry_dir(leaf)
        finally:
            os.umask(old)
        self.assertEqual(stat.S_IMODE(os.stat(leaf).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.dirname(leaf)).st_mode), 0o700)

    def test_existing_world_readable_registry_is_tightened(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        leaf = os.path.join(root, "reg")
        os.mkdir(leaf, 0o755)
        os.chmod(leaf, 0o755)
        ws.ensure_registry_dir(leaf)
        self.assertEqual(stat.S_IMODE(os.stat(leaf).st_mode), 0o700)

    def test_registry_owned_by_another_user_is_refused(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        leaf = os.path.join(root, "reg")
        os.mkdir(leaf, 0o700)
        with mock.patch.object(ws.os, "getuid", return_value=os.getuid() + 1):
            with self.assertRaises(PermissionError):
                ws.ensure_registry_dir(leaf)


class ChildEnvironment(unittest.TestCase):
    SECRETS = {"GRAIL_BUNDLE": "x", "GRAIL_MASTER_KEY": "x", "ZEROFS_PASSWORD": "x", "BOT_WS_PASSWORD": "x",
               "BOT_WS_PASSWORD_VOL": "x", "ZEROFS_PASSWORD_OTHER": "x", "BOT_WS_ACCESS_KEY": "x",
               "BOT_WS_SECRET_KEY": "x", "AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x",
               "AWS_SESSION_TOKEN": "x", "AWS_SECURITY_TOKEN": "x",
               "AWS_CONTAINER_AUTHORIZATION_TOKEN": "x"}

    def test_sanitized_env_drops_keys_and_passwords_keeps_the_rest(self):
        with mock.patch.dict(os.environ, dict(self.SECRETS, PATH="/bin", HOME="/h", AWS_REGION="auto")):
            env = ws.sanitized_child_env()
        self.assertFalse(set(self.SECRETS) & set(env))
        self.assertEqual((env["PATH"], env["HOME"], env["AWS_REGION"]), ("/bin", "/h", "auto"))

    def test_bot_ws_watchdog_spawn_uses_sanitized_env(self):
        bot = base.bot
        log = os.path.join(self.enterContext(tempfile.TemporaryDirectory()), "wd.log")
        with mock.patch.dict(os.environ, self.SECRETS), \
                mock.patch.object(bot.subprocess, "Popen") as popen:
            popen.return_value.pid = 1
            bot.spawn_watchdog("/nonexistent/state.json", log)
        env = popen.call_args.kwargs["env"]
        self.assertFalse(set(self.SECRETS) & set(env))


class ReviewRegressions(PitrFixture):
    def temp(self):
        return Path(self.enterContext(tempfile.TemporaryDirectory()))

    def prune(self):
        return self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)

    def test_delta_baseline_protects_older_referenced_packs(self):
        first = self.snap("1")
        (self.src / "delta.txt").write_text("delta")
        second = self.ps.snapshot(str(self.src))["uberblock"]
        refs = self.ps.fetch_manifest(second)["referenced_packs"]
        self.assertIn(first["cas_root"]["pack_key"], refs)
        third = self.snap("3")
        self.put_baseline([second])
        self.drop_from_ring({third["txg"]})
        self.prune()
        for pk in refs:
            self.assertIn(pk, self.objects.data)

    def test_overlapping_baseline_reuses_verified_manifests(self):
        ubs = [self.snap(t) for t in "12"]
        self.put_baseline(ubs)
        with mock.patch.object(self.ps, "fetch_manifest", wraps=self.ps.fetch_manifest) as fetch:
            self.prune()
        self.assertEqual(fetch.call_count, 2)

    def rewrite_baseline(self, **changes):
        key = self.ps.handover_baseline_key()
        b = json.loads(self.objects.data[key][2])
        for k, v in changes.items():
            if v == "__remove__":
                b.pop(k, None)
            else:
                b[k] = v
        b["sha256"] = pl.compute_canonical_sha256(b)
        self.objects.data[key] = (200, '"b2"', pl.canonical_json_bytes(b, omit_sha256=False))

    def test_invalid_baseline_structure_aborts(self):
        ubs = [self.snap(t) for t in "12"]
        self.drop_from_ring({2})
        for change in ({"open": "__remove__"}, {"open": "yes"}, {"entries": "__remove__"},
                       {"entries": {}}, {"dataset": "other"}, {"schema_version": 99}):
            with self.subTest(change=change):
                self.put_baseline(ubs)
                self.rewrite_baseline(**change)
                with self.assertRaises(pl.GCAbortError):
                    self.prune()
                self.assertIn(ubs[0]["cas_root"]["pack_key"], self.objects.data)

    def test_baseline_http_error_and_missing_manifest_abort(self):
        ubs = [self.snap(t) for t in "123"]
        self.put_baseline(ubs)
        self.drop_from_ring({3})
        real = self.ps.s3.get
        def get(key, *a, **kw):
            if key == self.ps.handover_baseline_key():
                return 500, None, b"error"
            return real(key, *a, **kw)
        with mock.patch.object(self.ps.s3, "get", side_effect=get):
            with self.assertRaises(pl.GCAbortError):
                self.prune()
        self.objects.data.pop(ubs[0]["cas_root"]["pack_key"])
        with self.assertRaises(pl.GCAbortError):
            self.prune()
        self.assertIn(ubs[1]["cas_root"]["pack_key"], self.objects.data)

    def test_restricted_file_modes_restore(self):
        # Snapshots cannot read unreadable source files, but restored modes may still be restrictive.
        self.snap("1")
        out = self.temp() / "r"
        real_chmod = os.chmod
        def chmod(path, mode, *a, **kw):
            if os.path.basename(os.fspath(path)) == "f1.txt":
                mode = 0
            return real_chmod(path, mode, *a, **kw)
        try:
            with mock.patch.object(pl.os, "chmod", chmod):
                self.ps.restore("latest", to_dir=str(out))
            self.assertEqual(stat.S_IMODE(os.stat(out / "f1.txt").st_mode), 0)
        finally:
            if (out / "f1.txt").exists():
                real_chmod(out / "f1.txt", 0o600)
        self.assertEqual((out / "f1.txt").read_text(), "1" * 50)

    def test_restore_fsync_or_traversal_failure_does_not_publish(self):
        self.snap("1")
        parent = self.temp()
        for promote in (False, True):
            dest = parent / ("p" if promote else "e")
            if promote:
                dest.mkdir()
                (dest / "old").write_text("old")
            real = os.fsync
            def failing(fd):
                if stat.S_ISREG(os.fstat(fd).st_mode):
                    raise OSError(errno.EIO, "I/O error")
                return real(fd)
            kwargs = dict(promote=True, target_dir=str(dest)) if promote else dict(to_dir=str(dest))
            with mock.patch.object(pl.os, "fsync", failing):
                with self.assertRaises(OSError):
                    self.ps.restore("latest", **kwargs)
            def badwalk(root, topdown=False, onerror=None, followlinks=False):
                onerror(OSError(errno.EIO, "cannot list"))
                return iter(())
            with mock.patch.object(pl.os, "walk", badwalk):
                with self.assertRaises(OSError):
                    self.ps.restore("latest", **kwargs)
            if promote:
                self.assertEqual((dest / "old").read_text(), "old")
            else:
                self.assertFalse(dest.exists())

    def test_promoted_restore_syncs_before_swap(self):
        self.snap("1")
        dest = self.temp() / "live"
        dest.mkdir()
        (dest / "old").write_text("old")
        synced = set()
        real_sync = os.fsync
        real_rename = os.rename
        def sync(fd):
            synced.add((os.fstat(fd).st_dev, os.fstat(fd).st_ino))
            return real_sync(fd)
        def rename(a, b):
            src = os.fspath(a)
            if ".keelstate-partial-" in os.path.basename(src):
                for root, dirs, files in os.walk(src):
                    for name in files:
                        st = os.stat(os.path.join(root, name))
                        self.assertIn((st.st_dev, st.st_ino), synced)
            return real_rename(a, b)
        with mock.patch.object(pl.os, "fsync", sync), mock.patch.object(pl.os, "rename", rename):
            self.ps.restore("latest", promote=True, target_dir=str(dest))
        self.assertEqual((dest / "f1.txt").read_text(), "1" * 50)

    def test_verify_only_does_not_fsync(self):
        self.snap("1")
        with mock.patch.object(pl.os, "fsync", side_effect=AssertionError("unexpected fsync")):
            self.assertTrue(self.ps.restore("latest", verify_only=True)["verified"])


class RegistryReview(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.chmod(self.root, 0o755)

    def test_custom_parents_are_not_changed(self):
        parent = self.root / "custom"
        parent.mkdir()
        os.chmod(parent, 0o755)
        leaf = parent / "reg"
        ws.ensure_registry_dir(str(leaf))
        with mock.patch.object(ws.tempfile, "gettempdir", return_value=str(self.root)):
            ws.ensure_registry_dir(str(leaf))
        self.assertEqual(stat.S_IMODE(os.stat(parent).st_mode), 0o755)
        self.assertEqual(stat.S_IMODE(os.stat(leaf).st_mode), 0o700)

    def test_custom_symlink_supported_default_symlink_refused(self):
        target = self.root / "target"
        target.mkdir()
        os.chmod(target, 0o755)
        link = self.root / "link"
        link.symlink_to(target, target_is_directory=True)
        ws.ensure_registry_dir(str(link))
        self.assertTrue(link.is_symlink())
        self.assertEqual(stat.S_IMODE(os.stat(target).st_mode), 0o700)
        default = self.root / f"grail-state-{os.getuid()}"
        default.symlink_to(target, target_is_directory=True)
        with mock.patch.object(ws.tempfile, "gettempdir", return_value=str(self.root)):
            with self.assertRaises(PermissionError):
                ws.ensure_registry_dir(str(default / "host"))
        self.assertFalse((target / "host").exists())

    def test_foreign_default_parent_is_refused_before_creating_child(self):
        default = self.root / f"grail-state-{os.getuid()}"
        default.mkdir(mode=0o755)
        with mock.patch.object(ws.tempfile, "gettempdir", return_value=str(self.root)):
            with mock.patch.object(ws.os, "getuid", return_value=os.getuid()):
                real = os.lstat
                def fake(path, *a, **kw):
                    st = real(path, *a, **kw)
                    if os.fspath(path) == str(default):
                        vals = list(st)
                        vals[4] = st.st_uid + 1
                        return os.stat_result(vals)
                    return st
                with mock.patch.object(ws.os, "lstat", fake):
                    with self.assertRaises(PermissionError):
                        ws.ensure_registry_dir(str(default / "host"))
        self.assertFalse((default / "host").exists())

    def test_first_use_by_lock_or_usage_creates_private_registry(self):
        a = self.root / "a"
        b = self.root / "b"
        with ws.workspace_lock(str(a), "vol"):
            pass
        ctl.r2_usage.record_ops(str(b), "vol", {"class_a": 1})
        for d in (a, b):
            self.assertEqual(stat.S_IMODE(os.stat(d).st_mode), 0o700)

    def test_cli_dispatch_checks_existing_registry_for_status_and_flush(self):
        reg = self.root / "reg"
        reg.mkdir()
        for command in ("status", "flush"):
            os.chmod(reg, 0o755)
            args = mock.Mock(cmd=command, dataset="vol")
            fn = mock.Mock(return_value=0)
            with mock.patch.object(sys, "argv", ["grailctl", command]), \
                 mock.patch.object(ctl, "_fast_parse", return_value=args), \
                 mock.patch.object(ctl, "_resolve_config", return_value=({"registry_dir": str(reg)}, {})), \
                 mock.patch.object(ctl, "_maybe_reexec_via_pp"), \
                 mock.patch.object(ctl, "cmd_" + command, fn):
                self.assertEqual(ctl._main_dispatch(), 0)
            fn.assert_called_once()
            self.assertEqual(stat.S_IMODE(os.stat(reg).st_mode), 0o700)

    def test_zerofs_flush_does_not_inherit_credentials(self):
        with mock.patch.dict(os.environ, ChildEnvironment.SECRETS), mock.patch.object(ws.subprocess, "run") as run:
            run.return_value.returncode = 0
            ws.zerofs_flush("zerofs", "/tmp/example.toml")
        self.assertFalse(set(ChildEnvironment.SECRETS) & set(run.call_args.kwargs["env"]))

    def test_all_engine_subprocesses_set_an_environment(self):
        root = Path(__file__).resolve().parents[1]
        for name in ("lib/bot_ws_lib.py", "bin/grailctl", "lib/grailctl_cli.py", "bin/bot-ws"):
            tree = ast.parse((root / name).read_text())
            for node in ast.walk(tree):
                if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and isinstance(node.func.value, ast.Name) and node.func.value.id == "subprocess"
                        and node.func.attr in ("run", "Popen", "call", "check_call", "check_output")):
                    self.assertTrue(any(k.arg == "env" for k in node.keywords), f"{name}:{node.lineno}")


class SecondReview(PitrFixture):
    def test_extract_reports_parent_sync_failure_as_warning(self):
        self.snap("1")
        out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "r"
        real = pl._fsync_dir
        def sync(path):
            if os.path.abspath(path) == str(out.parent):
                raise OSError(errno.EIO, "I/O error")
            return real(path)
        with mock.patch.object(pl, "_fsync_dir", sync):
            res = self.ps.restore("latest", to_dir=str(out))
        self.assertTrue(res["restored"])
        self.assertTrue(any("syncing its parent directory failed" in w for w in res["warnings"]))
        self.assertEqual((out / "f1.txt").read_text(), "1" * 50)

    def test_promoted_restore_reports_parent_sync_failure_as_warning(self):
        self.snap("1")
        dest = Path(self.enterContext(tempfile.TemporaryDirectory())) / "live"
        dest.mkdir()
        (dest / "old").write_text("old")
        real = pl._fsync_dir
        def sync(path):
            if os.path.abspath(path) == str(dest.parent):
                raise OSError(errno.EIO, "I/O error")
            return real(path)
        with mock.patch.object(pl, "_fsync_dir", sync):
            res = self.ps.restore("latest", promote=True, target_dir=str(dest))
        self.assertTrue(res["restored"])
        self.assertTrue(any("syncing its parent directory failed" in w for w in res["warnings"]))
        self.assertEqual((dest / "f1.txt").read_text(), "1" * 50)
        self.assertEqual(len(self.ps.list_history()["entries"]), 2)

    def test_direct_usage_access_validates_existing_registry(self):
        reg = Path(self.enterContext(tempfile.TemporaryDirectory())) / "reg"
        reg.mkdir()
        os.chmod(reg, 0o755)
        ctl.r2_usage.record_ops(str(reg), "vol", {"class_a": 1})
        self.assertEqual(stat.S_IMODE(os.stat(reg).st_mode), 0o700)
        os.chmod(reg, 0o755)
        ctl.r2_usage.get_month_usage(str(reg))
        self.assertEqual(stat.S_IMODE(os.stat(reg).st_mode), 0o700)
        with mock.patch.object(ws.os, "getuid", return_value=os.getuid() + 1):
            with self.assertRaises(PermissionError):
                ctl.r2_usage.get_month_usage(str(reg))


class FourthReview(PitrFixture):
    def test_restore_flushes_content_before_metadata_and_sqlite_check(self):
        f = self.src / "small"
        f.write_text("small content")
        os.utime(f, ns=(1_600_000_000_000_000_000, 1_600_000_000_000_000_000))
        self.ps.snapshot(str(self.src), full=True)
        out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "r"
        self.ps.restore("latest", to_dir=str(out))
        self.assertEqual((out / "small").stat().st_mtime_ns, 1_600_000_000_000_000_000)

        import sqlite3
        db = self.src / "data.sqlite"
        conn = sqlite3.connect(db)
        conn.execute("create table t (v text)")
        conn.execute("insert into t values ('x')")
        conn.commit()
        conn.close()
        self.ps.snapshot(str(self.src), full=True)
        seen = []
        real = pl.verify_restored_sqlite
        def check(path):
            seen.append(os.path.getsize(path))
            return real(path)
        with mock.patch.object(pl, "verify_restored_sqlite", check):
            self.assertTrue(self.ps.restore("latest", verify_only=True)["verified"])
        self.assertTrue(seen and all(n > 0 for n in seen))

    def test_first_reconcile_creates_private_registry(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        reg = root / "parent" / "reg"
        old = os.umask(0o022)
        try:
            with mock.patch.object(ctl, "_emit"):
                ctl.cmd_reconcile(ctl.build_parser().parse_args(["reconcile"]), {"registry_dir": str(reg), "host_id": "a"}, {})
        finally:
            os.umask(old)
        self.assertEqual(stat.S_IMODE(os.stat(reg).st_mode), 0o700)

    def test_default_registry_rejects_unsafe_host_id(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        other = root / "other"
        other.mkdir()
        os.chmod(other, 0o755)
        args = ctl.build_parser().parse_args(["status", "--dataset", "vol", "--r2-config", "none"])
        env = {k: v for k, v in os.environ.items() if k not in ("GRAIL_REGISTRY_DIR", "GRAIL_HOST_ID")}
        for host in (str(other), "../other", "..", "/"):
            with self.subTest(host=host), mock.patch.dict(os.environ, env, clear=True), \
                 mock.patch.object(ctl, "_load_raw_config", return_value={"host_id": host}), \
                 mock.patch.object(ctl, "_load_r2_config", return_value={}):
                with self.assertRaises(ctl.GrailError):
                    ctl._resolve_config(args)
        self.assertEqual(stat.S_IMODE(os.stat(other).st_mode), 0o755)

    def test_prune_cache_retains_only_entry_hashes(self):
        ubs = [self.snap(t) for t in "12"]
        with mock.patch.object(self.ps, "_legacy_baseline_packs", wraps=self.ps._legacy_baseline_packs) as spy:
            self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        cache = spy.call_args.args[0]
        self.assertEqual(cache, {u["sha256"] for u in ubs})


if __name__ == "__main__":
    unittest.main(verbosity=2)
