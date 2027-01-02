#!/usr/bin/env python3
"""Regression tests for the audit of changes merged after v0.1.2.

- SQLite detection never classifies a database as a plain file when the probe fails.
- sched_getaffinity failures fall back to os.cpu_count().
- reconcile keeps the pre---parallel meaning of abbreviations such as --p (--pp-bin).
- parallel reconcile re-checks Class A headroom when each restart is admitted.
"""
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import copy
import errno
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "experiments"))
import pitr_lib as p  # noqa: E402
from test_pitr_unit import MockS3Client  # noqa: E402

_loader = SourceFileLoader("grailctl_audit013", str(ROOT / "bin/grailctl"))
ctl = module_from_spec(spec_from_loader(_loader.name, _loader))
_loader.exec_module(ctl)


def make_wal_db(path):
    conn = sqlite3.connect(path)
    conn.execute("pragma journal_mode=wal")
    conn.execute("create table t(v text)")
    conn.execute("insert into t values ('committed')")
    conn.commit()
    return conn


class SqliteProbeFailSafeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="audit013-sqlite-")
        self.addCleanup(self.tmp.cleanup)
        self.src = Path(self.tmp.name) / "src"
        self.src.mkdir()
        self.db = self.src / "state.db"
        self.conn = make_wal_db(self.db)
        self.addCleanup(self.conn.close)
        for i in range(140):
            (self.src / f"f{i:03d}").write_bytes(b"x" * 10)
        self.store = p.PitrStore(s3=p.MeteredS3(MockS3Client()), base_prefix="test", dataset="ds",
                                 master_key="unit-test-master-key", host_id="host-a")

    def files(self, result):
        ub = result.get("uberblock")
        if ub is None:  # unchanged snapshot skipped: use the latest ring entry
            ring, _, _ = self.store.read_ring()
            ub = self.store._valid_entries(ring)[0][-1]
        manifest = self.store.fetch_manifest(ub)
        return {f["path"]: f for f in manifest["files"]}, ub

    def failing_open(self, err, count=1):
        real_open = os.open
        hits = []

        def opener(path, flags, *a, **k):
            if str(path) == str(self.db) and len(hits) < count:
                hits.append(1)
                raise err
            return real_open(path, flags, *a, **k)
        return mock.patch.object(p.os, "open", side_effect=opener), hits

    def test_probe_reraises_resource_errors_but_not_missing_files(self):
        with mock.patch.object(p.os, "open", side_effect=OSError(errno.EMFILE, "Too many open files")):
            with self.assertRaises(OSError):
                p.is_sqlite_file(str(self.src / "f001"))
        with mock.patch.object(p.os, "open", side_effect=PermissionError(errno.EACCES, "denied")):
            with self.assertRaises(p.SnapshotReadError):
                p.is_sqlite_file(str(self.src / "f001"))
        self.assertFalse(p.is_sqlite_file(str(self.src / "missing")))
        self.assertTrue(p.is_sqlite_file(str(self.db)))

    def test_transient_emfile_in_parallel_probe_retries_serially(self):
        first = self.store.snapshot(str(self.src), full=True)
        self.assertTrue(first["uberblock"].get("sqlite_checks"))
        (self.src / "f000").write_bytes(b"changed")
        patch, hits = self.failing_open(OSError(errno.EMFILE, "Too many open files"), count=1)
        with mock.patch.object(p, "_source_is_fuse", return_value=True), patch:
            res = self.store.snapshot(str(self.src))
        self.assertEqual(len(hits), 1)
        files, ub = self.files(res)
        self.assertTrue(files["state.db"].get("sqlite"))
        self.assertNotIn("state.db-wal", files)
        self.assertNotIn("state.db-shm", files)

    def test_persistent_emfile_aborts_snapshot(self):
        self.store.snapshot(str(self.src), full=True)
        (self.src / "f000").write_bytes(b"changed")
        patch, _ = self.failing_open(OSError(errno.EMFILE, "Too many open files"), count=10**6)
        with mock.patch.object(p, "_source_is_fuse", return_value=True), patch:
            with self.assertRaises(p.SnapshotReadError):
                self.store.snapshot(str(self.src))

    def test_other_probe_errors_abort_instead_of_plain_file(self):
        self.store.snapshot(str(self.src), full=True)
        (self.src / "f000").write_bytes(b"changed")
        patch, _ = self.failing_open(OSError(errno.EIO, "I/O error"), count=10**6)
        with mock.patch.object(p, "_source_is_fuse", return_value=True), patch:
            with self.assertRaises(p.SnapshotReadError):
                self.store.snapshot(str(self.src))

    def test_single_pass_sidecar_probe_error_does_not_keep_sidecars(self):
        # First snapshot: previous uberblock has no sqlite_checks, so the
        # single-pass path probes only databases that have -wal/-shm companions.
        patch, hits = self.failing_open(OSError(errno.EMFILE, "Too many open files"), count=10**6)
        with patch:
            with self.assertRaises(p.SnapshotReadError):
                self.store.snapshot(str(self.src), full=True)
        self.assertTrue(hits)

    def test_single_pass_detects_database_and_skips_sidecars(self):
        res = self.store.snapshot(str(self.src), full=True)
        files, _ = self.files(res)
        self.assertTrue(files["state.db"].get("sqlite"))
        self.assertNotIn("state.db-wal", files)

    def test_two_pass_file_replaced_by_database_is_not_stored_plain(self):
        first = self.store.snapshot(str(self.src), full=True)
        self.assertTrue(first["uberblock"].get("sqlite_checks"))
        victim = self.src / "f000"
        victim.write_bytes(b"plain")
        real = p.is_sqlite_file
        replaced = []

        def probe(path, vanished=None):
            result = real(path)
            if str(path) == str(victim) and not replaced:
                replaced.append(1)
                victim.unlink()
                conn = make_wal_db(victim)
                conn.close()
            return result
        with mock.patch.object(p, "is_sqlite_file", side_effect=probe):
            res = self.store.snapshot(str(self.src))
        self.assertEqual(replaced, [1])
        files, _ = self.files(res)
        self.assertTrue(files["f000"].get("sqlite"), "replaced database stored as a plain file")
        self.assertNotIn("f000-wal", files)

    def test_parallel_probe_nonretryable_error_wins_over_transient(self):
        # An EMFILE in an earlier batch must not hide an EIO in a later batch.
        self.store.snapshot(str(self.src), full=True)
        (self.src / "f000").write_bytes(b"changed")
        real_open = os.open
        seen = []

        def opener(path, flags, *a, **k):
            name = os.path.basename(str(path))
            if name == "f010" and "f010" not in seen:
                seen.append(name)
                raise OSError(errno.EMFILE, "Too many open files")
            if name == "f120" and "f120" not in seen:
                # One-shot read error: a serial retry would succeed and, if the
                # error were dropped, silently snapshot anyway.
                seen.append(name)
                raise OSError(errno.EIO, "Input/output error")
            return real_open(path, flags, *a, **k)
        with mock.patch.object(p, "_source_is_fuse", return_value=True), \
                mock.patch.object(p.os, "open", side_effect=opener):
            with self.assertRaises(p.SnapshotReadError) as cm:
                self.store.snapshot(str(self.src))
        self.assertIn("f010", seen)
        self.assertIn("f120", seen)
        self.assertIn("Input/output error", str(cm.exception))

    def test_single_pass_missed_sidecar_probe_still_skips_sidecars(self):
        # The preliminary sidecar-base probe reports "not a database" (for
        # example the file was replaced later); the content check must still
        # classify the database and drop its -wal/-shm.
        real = p.is_sqlite_file
        missed = []

        def probe(path, vanished=None):
            if str(path) == str(self.db):
                missed.append(1)
                return False
            return real(path, vanished)
        with mock.patch.object(p, "is_sqlite_file", side_effect=probe):
            res = self.store.snapshot(str(self.src), full=True)
        self.assertTrue(missed)
        files, ub = self.files(res)
        self.assertTrue(files["state.db"].get("sqlite"))
        self.assertNotIn("state.db-wal", files)
        self.assertNotIn("state.db-shm", files)
        out = Path(self.tmp.name) / "restore"
        self.store.restore(str(ub["txg"]), to_dir=str(out))
        conn = sqlite3.connect(out / "state.db")
        try:
            self.assertEqual(conn.execute("select v from t").fetchall(), [("committed",)])
        finally:
            conn.close()


class AffinityFallbackTests(unittest.TestCase):
    def test_compression_workers_fall_back_when_affinity_fails(self):
        chunks = [(str(i), os.urandom(1024 * 1024)) for i in range(3)]
        with mock.patch.object(p.os, "sched_getaffinity", side_effect=OSError(errno.EPERM, "denied"), create=True), \
                mock.patch.object(p.os, "cpu_count", return_value=3):
            self.assertEqual(p._compression_workers(chunks), 3)
        with mock.patch.object(p.os, "sched_getaffinity", side_effect=OSError(errno.EPERM, "denied"), create=True), \
                mock.patch.object(p.os, "cpu_count", return_value=None):
            self.assertEqual(p._compression_workers(chunks), 1)

    def test_parallel_decode_survives_affinity_failure(self):
        reader = p._ChunkReader(b"k" * 32)
        manifest = {"files": [{"chunks": [["a", 0, 0, 2 * 1024 * 1024, 0], ["b", 0, 0, 10, 0]]}],
                    "referenced_packs": ["p"]}
        scope_token = p._RING_VERIFY_SCOPE.set({"readers": []})
        try:
            with mock.patch.object(p.os, "sched_getaffinity", side_effect=PermissionError("blocked"), create=True), \
                    mock.patch.object(p.os, "cpu_count", return_value=4):
                reader.enable_parallel(manifest, {})
            self.assertEqual(getattr(reader, "workers", None), 4)
        finally:
            p._RING_VERIFY_SCOPE.reset(scope_token)
            reader.close()

class ReconcileAbbreviationTests(unittest.TestCase):
    def parse(self, *args):
        return ctl.build_parser().parse_args(["reconcile", *args])

    def test_legacy_p_abbreviation_still_means_pp_bin(self):
        for opt in ("--p", "--pp", "--pp-", "--pp-bi"):
            args = self.parse(opt, "/opt/pp-wrapper")
            self.assertEqual(args.pp_bin, "/opt/pp-wrapper", opt)
            self.assertIsNone(args.parallel, opt)
        self.assertEqual(self.parse("--p=/opt/pp-wrapper").pp_bin, "/opt/pp-wrapper")

    def test_parallel_spellings(self):
        for opt in ("--pa", "--par", "--parallel"):
            self.assertEqual(self.parse("--autostart", opt, "3").parallel, 3, opt)

    def test_cli_reconcile_with_p_does_not_fail_argument_parsing(self):
        r = subprocess.run([sys.executable, str(ROOT / "bin/grailctl"), "reconcile", "--p", "/nonexistent/pp", "--help"],
                           capture_output=True, text=True, timeout=60)
        self.assertNotIn("ambiguous option", r.stderr)
        self.assertEqual(r.returncode, 0, r.stderr)


class ParallelBudgetAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        reg = root / "reg"
        (reg / "workspaces").mkdir(parents=True)
        config = root / "config.json"
        config.write_text(json.dumps({
            "host_id": "host-a", "registry_dir": str(reg), "runtime_dir": str(root / "rt"),
            "mount_root": str(root / "mnt"), "datasets": [{"id": "ds-1"}, {"id": "ds-2"}],
            "budget": {"class_a_hard_limit": 1500},
        }))
        env = mock.patch.dict(os.environ, {"GRAIL_R2_CONFIG": "none", "HOME": str(root)})
        env.start()
        self.addCleanup(env.stop)
        args = ctl.build_parser().parse_args(["reconcile", "--config", str(config), "--r2-config", "none"])
        self.cfg, _ = ctl._resolve_config(args, dataset_override="ds-1")
        mem = mock.patch.object(ctl.lib, "read_mem_available_mib", return_value=64000)
        mem.start()
        self.addCleanup(mem.stop)

    def usage(self, total, **extra):
        value = {"total": {"class_a": total, "class_b": 0}, "dataset": {"class_a": 0, "class_b": 0},
                 "budget_state": "ok", "hard_limit": 1500}
        value.update(extra)
        return mock.patch.object(ctl.r2_usage, "get_month_usage", return_value=value)

    def admit_in_thread(self, admission, dsid):
        done = threading.Event()
        outcome = []

        def run():
            try:
                admission.check(self.cfg, dsid)
                outcome.append("admitted")
            except Exception as exc:
                outcome.append(exc)
            done.set()

        th = threading.Thread(target=run)
        th.start()
        return th, done, outcome

    def test_short_headroom_waits_for_in_flight_restart(self):
        admission = ctl._ParallelAdmission()
        admission.pending["ds-1"] = self.cfg
        with self.usage(1000):
            th, done, outcome = self.admit_in_thread(admission, "ds-2")
            try:
                self.assertFalse(done.wait(0.3), outcome)
            finally:
                admission.release("ds-1")
                th.join(5)
        self.assertEqual(outcome, ["admitted"])
        admission.release("ds-2")

    def test_sufficient_headroom_admits_concurrently(self):
        admission = ctl._ParallelAdmission()
        admission.pending["ds-1"] = self.cfg
        with self.usage(100):
            th, done, outcome = self.admit_in_thread(admission, "ds-2")
            self.assertTrue(done.wait(5))
            th.join(5)
        self.assertEqual(outcome, ["admitted"])

    def test_lone_restart_keeps_sequential_hard_limit_rule(self):
        admission = ctl._ParallelAdmission()
        with self.usage(1400):
            th, done, outcome = self.admit_in_thread(admission, "ds-2")
            self.assertTrue(done.wait(5))
            th.join(5)
        self.assertEqual(outcome, ["admitted"])

    def test_per_volume_headroom_of_in_flight_restart_is_rechecked(self):
        admission = ctl._ParallelAdmission()
        cfg1 = copy.deepcopy(self.cfg)
        cfg1["budget"] = dict(cfg1["budget"], class_a_hard_limit=0, per_volume_class_a_hard_limit=1500)
        self.cfg = copy.deepcopy(cfg1)
        admission.pending["ds-1"] = cfg1
        usage = {"total": {"class_a": 1500, "class_b": 0},
                 "by_volume": {"ds-1": {"class_a": 1400}, "ds-2": {"class_a": 100}},
                 "budget_state": "ok", "hard_limit": 0}
        with mock.patch.object(ctl.r2_usage, "get_month_usage", return_value=usage):
            th, done, outcome = self.admit_in_thread(admission, "ds-2")
            try:
                self.assertFalse(done.wait(0.3), outcome)
            finally:
                admission.release("ds-1")
                th.join(5)
        self.assertEqual(outcome, ["admitted"])
        admission.release("ds-2")


if __name__ == "__main__":
    unittest.main()
