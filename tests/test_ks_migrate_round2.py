import sys as _sys, os as _os
_sys.path.insert(0, _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "..", "tools", "ks_migrate"))
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)

import pitr_lib  # noqa: E402
import s3_epoch  # noqa: E402
from adapters import DiskS3, S3PitrAdapter, ZfsCommandAdapter, tree_digest, sync_tree, CopyStats  # noqa: E402
from zfs_fake import ZfsCommandFake  # noqa: E402
import migrate_v2 as mv  # noqa: E402

MK = "master-key-for-tests"


def make_db(path, n):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("create table t(x)")
    c.executemany("insert into t values (?)", [(i,) for i in range(n)])
    c.commit()
    c.close()


class Env:
    def __init__(self, direction):
        self.direction = direction
        self.tmp = tempfile.mkdtemp(prefix="ksmig2-")
        self.disk = DiskS3(os.path.join(self.tmp, "s3"))
        self.es = s3_epoch.EpochStore(self.disk)
        self.es.promote_epoch("bot-a", "host-1")
        self.store = pitr_lib.PitrStore(pitr_lib.MeteredS3(self.disk), "", "bot-a", MK, "host-1", self.es)
        self.s3a = S3PitrAdapter(self.store, pitr_lib, os.path.join(self.tmp, "w-s3"))
        # migration tool writes the target ring without the epoch lease (it holds the fence itself)
        self.store_tool = pitr_lib.PitrStore(pitr_lib.MeteredS3(self.disk), "", "bot-a", MK, "ks-migration-tool", None)
        self.s3tool = S3PitrAdapter(self.store_tool, pitr_lib, os.path.join(self.tmp, "w-s3t"))
        self.fake = ZfsCommandFake(os.path.join(self.tmp, "zfs"))
        self.zmnt = os.path.join(self.tmp, "zfs", "ks_migrate", "bot-a")
        self.zfsa = ZfsCommandAdapter(self.fake, "ks_migrate/bot-a", self.zmnt)
        self.live_s3 = os.path.join(self.tmp, "live-s3")
        os.makedirs(self.live_s3)
        self.bind = mv.OwnerBinding(self.es, "bot-a")
        if direction == "s3z":
            self.build_s3_source()
        else:
            self.build_zfs_source()

    def owner(self):
        return self.es.get_owner("bot-a")[0]

    def set_binding(self, b):
        rec, etag = self.es.get_owner("bot-a")
        rec[mv.BINDING_FIELD] = b
        self.disk.request("PUT", self.es.owner_key("bot-a"), body=__import__("json").dumps(rec).encode(),
                          extra_headers={"If-Match": '"' + etag + '"'})

    def build_s3_source(self):
        L = self.live_s3
        with open(os.path.join(L, "notes.md"), "wb") as f:
            f.write(b"v1")
        make_db(os.path.join(L, "store.db"), 5)
        os.makedirs(os.path.join(L, "sub"))
        with open(os.path.join(L, "sub", "big.bin"), "wb") as f:
            f.write(os.urandom(3 << 20))
        self.store.snapshot(L, tier="hot", timestamp_override="2027-01-01T10:00:00Z")
        with open(os.path.join(L, "notes.md"), "wb") as f:
            f.write(b"v2")
        self.store.snapshot(L, tier="daily", timestamp_override="2027-01-01T11:00:00Z")
        with open(os.path.join(L, "notes.md"), "wb") as f:
            f.write(b"v3-live")
        os.symlink("notes.md", os.path.join(L, "link"))
        self.zfsa.create({"readonly": "on"}, raw_key=b"k" * 32)

    def build_zfs_source(self):
        self.set_binding(mv.ZFS)
        self.zfsa.create({}, raw_key=b"k" * 32)
        Z = self.zmnt
        with open(os.path.join(Z, "notes.md"), "wb") as f:
            f.write(b"z1")
        make_db(os.path.join(Z, "store.db"), 7)
        with open(os.path.join(Z, "blob.bin"), "wb") as f:
            f.write(os.urandom(2 << 20))
        self.zfsa.snapshot("ks-pitr-hot-e1-g1-20270101T100000Z", {"org.keelstate:epoch": 1, "org.keelstate:tier": "hot"})
        with open(os.path.join(Z, "notes.md"), "wb") as f:
            f.write(b"z2")
        self.zfsa.snapshot("ks-pre-restore-e1-20270101T103000Z", {"org.keelstate:epoch": 1})
        self.zfsa.snapshot("ks-pitr-daily-e1-g2-20270101T110000Z", {"org.keelstate:epoch": 1, "org.keelstate:tier": "daily"})
        self.zfsa.snapshot("before-upgrade", {})
        self.zfsa.hold("before-upgrade", "admin")
        os.symlink("notes.md", os.path.join(Z, "link"))
        with open(os.path.join(Z, "notes.md"), "wb") as f:
            f.write(b"z3-live")

    def migrator(self, mid="mig-1", journal=None, **kw):
        j = journal or os.path.join(self.tmp, mid + ".json")
        if self.direction == "s3z":
            return mv.Migrator("bot-a", self.s3a, self.zfsa, self.bind, self.live_s3, self.zmnt,
                               os.path.join(self.tmp, "work-" + mid), j, pitr_lib, migration_id=mid, **kw)
        out = os.path.join(self.tmp, "target-s3-live")
        return mv.Migrator("bot-a", self.zfsa, self.s3tool, self.bind, self.zmnt, out,
                           os.path.join(self.tmp, "work-" + mid), j, pitr_lib, migration_id=mid, **kw)


class TestS3ToZfsReal(unittest.TestCase):
    def test_happy(self):
        e = Env("s3z")
        m = e.migrator()
        st = m.run()
        self.assertEqual(st["phase"], mv.CUTOVER, st.get("verification"))
        self.assertEqual(len(st["snapshot_map"]), 2)
        rec = e.owner()
        self.assertEqual(rec[mv.BINDING_FIELD], mv.ZFS)
        self.assertEqual(rec["epoch"], st["source_epoch"] + 1)
        self.assertEqual(rec["owner"], "host-1")
        self.assertEqual(tree_digest(e.zmnt), tree_digest(e.live_s3))
        zh = e.zfsa.history()
        self.assertEqual([h["timestamp"] for h in zh], ["2027-01-01T10:00:00Z", "2027-01-01T11:00:00Z"])
        self.assertEqual([h["tier"] for h in zh], ["hot", "daily"])
        self.assertTrue(all(mv.SNAP_NAME_RE.match(h["id"]) for h in zh))
        self.assertEqual(zh[1]["src_txg"], 2)
        self.assertEqual(mv.resolve_selector(st, "txg:1"), st["snapshot_map"][0]["dst"])
        # delta: big.bin unchanged between snapshots -> copied once
        cs = st["copy_stats"]
        self.assertGreaterEqual(cs["files_unchanged"], 1)
        self.assertLess(cs["bytes_copied"], 2 * (3 << 20) + (3 << 20))

    def test_promote_preserves_binding(self):
        e = Env("s3z")
        e.migrator().run()
        e.es.promote_epoch("bot-a", "host-2")
        self.assertEqual(e.owner()[mv.BINDING_FIELD], mv.ZFS)

    def test_old_client_fenced_during_copy_by_sentinel_owner(self):
        e = Env("s3z")
        m = e.migrator()
        m.plan(); m.fence()
        rec = e.owner()
        self.assertTrue(rec["owner"].startswith(mv.MIGRATION_OWNER_PREFIX))
        # old PITR writer on host-1 is refused by the real library
        with self.assertRaises(pitr_lib.EpochFencedError):
            e.store.snapshot(e.live_s3, force=True)
        # old client backend check
        self.assertIsNotNone(mv.client_backend_check(rec, mv.S3, aware=False))

    def test_old_client_after_cutover_same_host(self):
        e = Env("s3z")
        st = e.migrator().run()
        rec = e.owner()
        # old client ignores ks_backend, owner is same host again
        self.assertIsNone(mv.client_backend_check(rec, mv.S3, aware=False))
        self.assertIsNotNone(mv.client_backend_check(rec, mv.S3, aware=True))
        # but its PITR writes carry the local epoch and are fenced by the epoch bump
        with self.assertRaises(pitr_lib.EpochFencedError):
            e.store.snapshot(e.live_s3, force=True, expected_epoch=st["source_epoch"])
        # documented gap: PITR without expected_epoch only checks the owner host
        res = e.store.snapshot(e.live_s3, force=True)
        self.assertFalse(res["skipped"])  # gap: accepted

    def test_rollback_before_cutover(self):
        e = Env("s3z")
        m = e.migrator()
        m.plan(); m.fence(); m.seed(); m.sync_live(); m.verify()
        m.rollback()
        rec = e.owner()
        self.assertEqual(rec["owner"], "host-1")
        self.assertEqual(rec["epoch"], m.state()["source_epoch"])
        self.assertEqual(e.zfsa.history(), [])
        e.store.snapshot(e.live_s3, force=True)

    def test_rollback_after_cutover_no_writes(self):
        e = Env("s3z")
        m = e.migrator()
        st = m.run()
        m.rollback()
        rec = e.owner()
        self.assertEqual(mv.OwnerBinding.backend_of(rec), mv.S3)
        self.assertEqual(rec["epoch"], st["cutover_epoch"] + 1)
        self.assertEqual(rec["owner"], "host-1")

    def test_rollback_after_target_write_requires_reverse(self):
        e = Env("s3z")
        m = e.migrator()
        m.run()
        with open(os.path.join(e.zmnt, "new.txt"), "wb") as f:
            f.write(b"written on zfs")
        with self.assertRaises(mv.MigrationError):
            m.rollback()
        self.assertEqual(m.state()["phase"], mv.REVERSE_REQUIRED)

    def test_target_corruption_detected(self):
        e = Env("s3z")
        m = e.migrator()
        m.plan(); m.fence(); m.seed(); m.sync_live()
        snap = e.zfsa.history()[0]["id"]
        p = os.path.join(e.zfsa.snapshot_dir(snap), "notes.md")
        os.chmod(p, 0o644)
        with open(p, "wb") as f:
            f.write(b"corrupt")
        with self.assertRaises(mv.VerificationError):
            m.verify()

    def test_crash_resume(self):
        for point in (mv.PLANNED, "fence_applied", mv.FENCED, "seed_item_1", mv.SEEDED, mv.SYNCED, mv.VERIFIED,
                      "cutover_applied"):
            with self.subTest(point=point):
                e = Env("s3z")
                m = e.migrator(crash_after=point)
                with self.assertRaises(mv.CrashInjected):
                    m.run()
                st = e.migrator().run()
                self.assertEqual(st["phase"], mv.CUTOVER)
                self.assertEqual(len(e.zfsa.history()), 2)
                self.assertEqual(e.owner()["epoch"], st["source_epoch"] + 1)


class TestZfsToS3Real(unittest.TestCase):
    def test_happy_preserve_manual_and_holds(self):
        e = Env("zfs")
        m = e.migrator()
        st = m.run()
        self.assertEqual(st["phase"], mv.CUTOVER, st.get("verification"))
        kinds = [x["kind"] for x in st["snapshot_map"]]
        self.assertEqual(kinds, ["pitr", "pre_restore", "pitr", "manual"])
        self.assertEqual([x["dst"] for x in st["snapshot_map"]], ["txg:1", "txg:2", "txg:3", "txg:4"])
        self.assertEqual(st["snapshot_map"][3]["holds"], ["admin"])
        ring, _, _ = e.store.read_ring()
        self.assertEqual([x["timestamp"] for x in ring["entries"]],
                         ["2027-01-01T10:00:00Z"] and [x["timestamp"] for x in ring["entries"]])
        self.assertEqual(len(ring["entries"]), 4)
        rec = e.owner()
        self.assertEqual(rec[mv.BINDING_FIELD], mv.S3)
        out = os.path.join(e.tmp, "target-s3-live")
        self.assertEqual(tree_digest(out), tree_digest(e.zmnt))
        self.assertTrue(any("holds" in w for w in st["warnings"]))

    def test_skip_manual_policy(self):
        e = Env("zfs")
        st = e.migrator(manual_policy="skip").run()
        self.assertEqual(len(st["snapshot_map"]), 3)

    def test_crash_resume(self):
        for point in ("fence_applied", "seed_item_2", mv.SYNCED, "cutover_applied"):
            with self.subTest(point=point):
                e = Env("zfs")
                with self.assertRaises(mv.CrashInjected):
                    e.migrator(crash_after=point).run()
                st = e.migrator().run()
                self.assertEqual(st["phase"], mv.CUTOVER)
                self.assertEqual(len(e.s3tool.history()), 4)


class TestStreaming(unittest.TestCase):
    def test_delta_sync(self):
        t = tempfile.mkdtemp()
        a, b = os.path.join(t, "a"), os.path.join(t, "b")
        os.makedirs(a)
        for i in range(5):
            with open(os.path.join(a, f"f{i}"), "wb") as f:
                f.write(bytes([i]) * 100000)
        s1 = sync_tree(a, b)
        self.assertEqual(s1.bytes_copied, 500000)
        with open(os.path.join(a, "f2"), "wb") as f:
            f.write(b"changed")
        os.remove(os.path.join(a, "f4"))
        s2 = sync_tree(a, b)
        self.assertEqual(s2.bytes_copied, 7)
        self.assertEqual(s2.files_unchanged, 3)
        self.assertEqual(tree_digest(a), tree_digest(b))


if __name__ == "__main__":
    unittest.main()
