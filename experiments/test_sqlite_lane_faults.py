#!/usr/bin/env python3
"""Deterministic fault-injection tests for SQLite lane shipping and restore."""
import os, sys, sqlite3, tempfile, unittest, shutil, json, traceback
from pathlib import Path
from unittest import mock
WT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(WT, "lib"))
sys.path.insert(0, os.path.join(WT, "experiments"))
import sqlite_lane as sl
import sqlite_lane_gc as gc
from test_sqlite_lane_review import FakeStore, SimulatedCrash, PW


class Env:
    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="kssql-fault-")
        self.db = os.path.join(self.tmp.name, "app.db")
        self.conn = sqlite3.connect(self.db, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA wal_autocheckpoint=0")
        self.conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        self.store = FakeStore()
        self.state = os.path.join(self.tmp.name, "state.json")
        self.n = 0

    def add(self, k=1):
        for _ in range(k):
            self.n += 1
            self.conn.execute("INSERT INTO t VALUES (?, ?)", (self.n, "v%d" % self.n))

    def rows(self):
        return self.conn.execute("SELECT id FROM t ORDER BY id").fetchall()

    def shipper(self, **kw):
        a = dict(db_id="db", password=PW, state_file=self.state)
        a.update(kw)
        return sl.SqliteLaneShipper(self.store, "ds", "host-a", self.db, 1, **a)

    def restored(self, out=None):
        out = out or os.path.join(self.tmp.name, "out-%d.db" % len(os.listdir(self.tmp.name)))
        sl.restore_sqlite_lane(self.store, "ds", "db", out, password=PW)
        c = sqlite3.connect(out)
        try:
            assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            return c.execute("SELECT id FROM t ORDER BY id").fetchall()
        finally:
            c.close()

    def close(self):
        self.conn.close()
        self.tmp.cleanup()


class FaultTests(unittest.TestCase):
    def setUp(self):
        self.e = Env()

    def tearDown(self):
        self.e.close()

    # --- concurrent shippers -------------------------------------------------
    def test_shippers_without_state_file_do_not_strand_newer_commits(self):
        e = self.e
        e.add(3)
        a = e.shipper(state_file=None)
        a.sync_once(); e.add(1); a.sync_once()
        b = e.shipper(state_file=None)  # second shipper starts a newer generation
        b.sync_once()
        for _ in range(2):
            e.add(1); a.sync_once()
        self.assertEqual(e.restored(), e.rows())

    def test_shippers_sharing_state_file_stay_consistent(self):
        e = self.e
        e.add(3)
        a = e.shipper(); a.sync_once(); e.add(1); a.sync_once()
        b = e.shipper(); b.sync_once()
        for _ in range(3):
            e.add(1); a.sync_once()
        self.assertEqual(e.restored(), e.rows())

    # --- crashes between steps ----------------------------------------------
    def _crash_after(self, obj, name):
        orig = getattr(obj, name)
        def hook(*a, **k):
            orig(*a, **k)
            raise SimulatedCrash()
        setattr(obj, name, hook)

    def test_crash_after_base_put_before_state_save(self):
        e = self.e
        e.add(3)
        sh = e.shipper()
        self._crash_after(sh, "_upload_captured_base")
        with self.assertRaises(SimulatedCrash):
            sh.sync_once()
        e.add(1)
        e.shipper().sync_once()
        self.assertEqual(e.restored(), e.rows())

    def test_crash_after_wal_put_before_state_save(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once(); e.add(2)
        def boom():
            raise SimulatedCrash()
        sh._save_state = boom
        with self.assertRaises(SimulatedCrash):
            sh.sync_once()
        e.add(1)
        sh2 = e.shipper(); sh2.sync_once()
        self.assertEqual(e.restored(), e.rows())

    # --- checkpoints, VACUUM, journal mode -----------------------------------
    def test_restart_checkpoint_between_scan_and_wal_put(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once(); e.add(2)
        op = sh._put_object
        def put(key, data, **kw):
            if "/wal-" in key and not getattr(put, "done", False):
                put.done = True
                c = sqlite3.connect(e.db, isolation_level=None)
                c.execute("PRAGMA wal_checkpoint(RESTART)")
                c.execute("INSERT INTO t VALUES (50, 'r')")
                c.close()
            return op(key, data, **kw)
        sh._put_object = put
        sh.sync_once()
        e.shipper().sync_once()
        self.assertEqual(e.restored(), e.rows())

    def test_vacuum_and_page_size_change(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once(); e.add(2); sh.sync_once()
        e.conn.execute("VACUUM")
        sh.sync_once(); e.add(1); sh.sync_once()
        self.assertEqual(e.restored(), e.rows())
        e.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        e.conn.execute("PRAGMA page_size=8192"); e.conn.execute("VACUUM")
        e.add(2); sh.sync_once()
        self.assertEqual(e.restored(), e.rows())

    def test_journal_mode_delete_roundtrip(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once(); e.add(2); sh.sync_once()
        e.conn.execute("PRAGMA journal_mode=DELETE")
        e.add(2); sh.sync_once()
        self.assertEqual(e.restored(), e.rows())
        e.conn.execute("PRAGMA journal_mode=WAL"); e.conn.execute("PRAGMA wal_autocheckpoint=0")
        e.add(1); sh.sync_once()
        self.assertEqual(e.restored(), e.rows())

    # --- GC ------------------------------------------------------------------
    def test_gc_interrupted_after_base_delete_keeps_restorable_head(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once()
        for _ in range(4):
            e.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"); e.add(1); sh.sync_once()
        cl = e.store.client; orig = cl.request; n = [0]
        def req(method, key="", body=b"", query=None, extra_headers=None):
            if method == "DELETE":
                n[0] += 1
                if n[0] == 2:
                    raise SimulatedCrash()
            return orig(method, key, body, query, extra_headers)
        cl.request = req
        with self.assertRaises(SimulatedCrash):
            gc.gc_sqlite_lane(e.store, "ds", "db", "host-a", 1, keep_previous=1, password=PW)
        cl.request = orig
        self.assertEqual(e.restored(), e.rows())
        gc.gc_sqlite_lane(e.store, "ds", "db", "host-a", 1, keep_previous=1, password=PW)
        self.assertEqual(e.restored(), e.rows())

    # --- partial chains ------------------------------------------------------
    def test_missing_middle_segment_fails_closed_without_touching_destination(self):
        e = self.e
        e.add(3)
        sh = e.shipper(); sh.sync_once()
        e.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"); e.add(2); sh.sync_once()
        e.add(2); sh.sync_once(); e.add(2); sh.sync_once()
        mid = [k for k in e.store.client.objects if "gen-000002/wal-00000002-00000004" in k]
        self.assertEqual(len(mid), 1)
        del e.store.client.objects[mid[0]]
        out = os.path.join(e.tmp.name, "dest-keep.db")
        with open(out, "wb") as f:
            f.write(b"previous")
        with self.assertRaises(sl.SqliteLaneError) as cm:
            sl.restore_sqlite_lane(e.store, "ds", "db", out, password=PW)
        self.assertEqual(cm.exception.reason, "wal_gap")
        with open(out, "rb") as f:
            self.assertEqual(f.read(), b"previous")


def make_destination(path, kind):
    """Create a destination whose latest committed data may exist only in a sidecar."""
    if kind == "opaque":
        for suf, data in (("", b"previous database"), ("-wal", b"previous-wal"),
                          ("-shm", b"previous-shm"), ("-journal", b"previous-journal")):
            with open(path + suf, "wb") as f:
                f.write(data)
        return
    c = sqlite3.connect(path, isolation_level=None)
    if kind == "journal":
        c.execute("PRAGMA journal_mode=DELETE")
        c.execute("CREATE TABLE old(x)")
        c.execute("INSERT INTO old VALUES (42)")
        c.execute("PRAGMA cache_size=1")
        c.execute("BEGIN IMMEDIATE")
        c.execute("UPDATE old SET x=99")
        c.executemany("INSERT INTO old VALUES (?)", [(b"x" * 3000,) for _ in range(50)])
    else:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA wal_autocheckpoint=0")
        c.execute("CREATE TABLE old(x)")
        c.execute("INSERT INTO old VALUES (42)")
    # Called in a forked child: leave sidecars as a killed process would.
    if kind == "readonly":
        os.chmod(path, 0o400)



def inspect_db(path):
    if not os.path.lexists(path):
        return "missing"
    c = sqlite3.connect(path)
    try:
        tables = [r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        if c.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            return "corrupt"
        if tables == ["old"]:
            return ("old", c.execute("SELECT x FROM old").fetchall())
        if tables == ["t"]:
            return ("new", c.execute("SELECT id FROM t ORDER BY id").fetchall())
        return ("unexpected", tables)
    except sqlite3.Error as e:
        return ("error", str(e))
    finally:
        c.close()


class RestorePublicationCrashTests(unittest.TestCase):
    """Kill restore before and after every filesystem mutation and fsync."""

    @classmethod
    def setUpClass(cls):
        cls.e = Env()
        cls.e.add(2)
        cls.e.shipper().sync_once()
        real_derive = sl._derive_key
        cache = {}

        def derive(password, dataset):
            k = (password, dataset)
            if k not in cache:
                cache[k] = real_derive(password, dataset)
            return cache[k]

        cls.patch = mock.patch.object(sl, "_derive_key", side_effect=derive)
        cls.patch.start()
        sl.restore_sqlite_lane(cls.e.store, "ds", "db", os.path.join(cls.e.tmp.name, "warm.db"), password=PW)
        cls.fixtures = {}
        for kind in ("wal", "journal", "readonly", "opaque"):
            d = os.path.join(cls.e.tmp.name, "fixture-" + kind)
            os.mkdir(d)
            pid = os.fork()
            if pid == 0:
                code = 0
                try:
                    make_destination(os.path.join(d, "dest.db"), kind)
                except BaseException:
                    traceback.print_exc()
                    code = 1
                os._exit(code)
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0
            cls.fixtures[kind] = d

    @classmethod
    def tearDownClass(cls):
        cls.patch.stop()
        cls.e.close()

    def setUp(self):
        self.n = 0

    def new_dest(self, kind):
        self.n += 1
        d = tempfile.mkdtemp(prefix="case-", dir=self.e.tmp.name)
        for name in os.listdir(self.fixtures[kind]):
            shutil.copy2(os.path.join(self.fixtures[kind], name), os.path.join(d, name))
        return d, os.path.join(d, "dest.db")

    def run_child(self, dst, crash_at=None, recovery=False):
        """Run restore in a child; return (exit code, trace). crash_at is a 1-based event index."""
        trace_file = os.path.join(os.path.dirname(dst), "trace.json")
        pid = os.fork()
        if pid == 0:
            code = 0
            trace = []

            def event(label):
                trace.append(label)
                if crash_at == len(trace):
                    with open(trace_file, "w") as f:
                        json.dump(trace, f)
                    os._exit(137)

            def wrap(owner, name):
                orig = getattr(owner, name)

                def inner(*args, **kw):
                    target = args[0] if args else ""
                    if name == "fsync":
                        try:
                            target = os.readlink("/proc/self/fd/%d" % args[0])
                        except OSError:
                            target = ""
                    detail = name + " " + os.path.basename(os.fspath(target)) if isinstance(target, (str, bytes, os.PathLike)) else name
                    event("before " + detail)
                    result = orig(*args, **kw)
                    event("after " + detail)
                    return result
                setattr(owner, name, inner)

            try:
                for name in ("replace", "rename", "unlink", "remove", "link", "fsync"):
                    wrap(os, name)
                if hasattr(sl, "_checkpoint_restore_db"):
                    wrap(sl, "_checkpoint_restore_db")
                store = self.e.store
                if recovery:
                    # Fail retrieval after any startup recovery, to inspect the recovered destination.
                    saved = dict(store.client.objects)
                    for k in list(store.client.objects):
                        if k.endswith("base.db.z"):
                            store.client.objects[k] = b"garbage"
                try:
                    sl.restore_sqlite_lane(store, "ds", "db", dst, password=PW)
                except sl.SqliteLaneError:
                    if not recovery:
                        raise
            except BaseException:
                traceback.print_exc()
                code = 1
            with open(trace_file, "w") as f:
                json.dump(trace, f)
            os._exit(code)
        _, status = os.waitpid(pid, 0)
        with open(trace_file) as f:
            trace = json.load(f)
        return os.waitstatus_to_exitcode(status), trace

    def opaque_state(self, dst):
        result = {}
        for suf in ("", "-wal", "-shm", "-journal"):
            if os.path.lexists(dst + suf):
                with open(dst + suf, "rb") as f:
                    result[suf] = f.read()
        return result

    def assert_no_undo(self, dst):
        self.assertFalse(os.path.lexists(dst + ".ks-restore-undo"))

    def check_every_crash(self, kind):
        d, dst = self.new_dest(kind)
        original = self.opaque_state(dst)
        code, trace = self.run_child(dst)
        self.assertEqual(code, 0, trace)
        self.assertEqual(inspect_db(dst), ("new", self.e.rows()))
        self.assert_no_undo(dst)
        self.assertGreater(len(trace), 4)

        for i, label in enumerate(trace, 1):
            with self.subTest(kind=kind, crash=i, event=label):
                d, dst = self.new_dest(kind)
                code, _ = self.run_child(dst, crash_at=i)
                self.assertEqual(code, 137)
                if kind != "opaque":
                    # Another process opening the destination immediately after the crash must
                    # see either the complete old database or the restored one.
                    self.assertTrue(os.path.lexists(dst))
                    state = inspect_db(dst)
                    self.assertIn(state, [("old", [(42,)]), ("new", self.e.rows())])
                    code, _ = self.run_child(dst, recovery=True)
                    self.assertEqual(code, 0)
                    self.assertEqual(inspect_db(dst), state)
                else:
                    published = os.path.exists(dst) and Path(dst).read_bytes()[:16] == b"SQLite format 3\x00"

                    if os.path.lexists(dst + ".ks-restore-undo"):
                        new = os.path.join(dst + ".ks-restore-undo", "new")
                        published = os.path.exists(dst) and os.path.samefile(dst, new)
                    code, _ = self.run_child(dst, recovery=True)
                    self.assertEqual(code, 0)
                    if published:
                        self.assertEqual(inspect_db(dst), ("new", self.e.rows()))
                        for suf in ("-wal", "-shm", "-journal"):
                            self.assertFalse(os.path.lexists(dst + suf))
                    else:
                        self.assertEqual(self.opaque_state(dst), original)
                self.assert_no_undo(dst)
                code, _ = self.run_child(dst)
                self.assertEqual(code, 0)
                self.assertEqual(inspect_db(dst), ("new", self.e.rows()))
                shutil.rmtree(d)

    def test_crash_at_every_step_wal_destination(self):
        self.check_every_crash("wal")

    def test_crash_at_every_step_rollback_journal_destination(self):
        self.check_every_crash("journal")

    @unittest.skipIf(os.geteuid() == 0, "root can write to read-only files")
    def test_crash_at_every_step_readonly_destination(self):
        self.check_every_crash("readonly")

    def test_crash_at_every_step_opaque_destination_and_recovery(self):
        self.check_every_crash("opaque")
        # Leave an interrupted restore with all old sidecars removed, then crash recovery itself.
        d, dst = self.new_dest("opaque")
        original = self.opaque_state(dst)
        _, trace = self.run_child(dst)
        d, dst = self.new_dest("opaque")
        publish = next(i for i, x in enumerate(trace, 1) if x == "before replace restored.db")
        code, _ = self.run_child(dst, crash_at=publish)
        self.assertEqual(code, 137)

        snapshot = tempfile.mkdtemp(prefix="snapshot-", dir=self.e.tmp.name)
        shutil.rmtree(snapshot)
        shutil.copytree(d, snapshot)
        code, recovery_trace = self.run_child(dst, recovery=True)
        self.assertEqual(code, 0)
        self.assertEqual(self.opaque_state(dst), original)
        for i in range(1, len(recovery_trace) + 1):
            with self.subTest(recovery=i, event=recovery_trace[i - 1]):
                shutil.rmtree(d)
                shutil.copytree(snapshot, d)
                # The snapshot precedes publication, so the destination and the new database
                # are distinct files even after copying.
                code, _ = self.run_child(dst, crash_at=i, recovery=True)
                self.assertEqual(code, 137)
                code, _ = self.run_child(dst, recovery=True)
                self.assertEqual(code, 0)
                self.assertEqual(self.opaque_state(dst), original)
                self.assert_no_undo(dst)

    def test_busy_destination_is_not_replaced(self):
        d, dst = self.new_dest("wal")
        reader = sqlite3.connect(dst, isolation_level=None)
        try:
            reader.execute("BEGIN")
            reader.execute("SELECT * FROM old").fetchall()
            writer = sqlite3.connect(dst, isolation_level=None)
            writer.execute("INSERT INTO old VALUES (43)")
            writer.close()
            with self.assertRaises(sl.SqliteLaneError) as cm:
                sl.restore_sqlite_lane(self.e.store, "ds", "db", dst, password=PW)
            self.assertEqual(cm.exception.reason, "restore_destination_busy")
            self.assertTrue(os.path.exists(dst + "-wal"))
        finally:
            reader.close()
        self.assertEqual(inspect_db(dst), ("old", [(42,), (43,)]))


    def test_persistent_inactive_rollback_journal_can_be_replaced(self):
        d = tempfile.mkdtemp(prefix="case-", dir=self.e.tmp.name)
        dst = os.path.join(d, "dest.db")
        c = sqlite3.connect(dst, isolation_level=None)
        c.execute("PRAGMA journal_mode=PERSIST")
        c.execute("CREATE TABLE old(x)")
        c.execute("INSERT INTO old VALUES (42)")
        c.close()
        self.assertGreater(os.path.getsize(dst + "-journal"), 0)
        sl.restore_sqlite_lane(self.e.store, "ds", "db", dst, password=PW)
        self.assertEqual(inspect_db(dst), ("new", self.e.rows()))
        self.assertFalse(os.path.lexists(dst + "-journal"))


if __name__ == "__main__":
    unittest.main()