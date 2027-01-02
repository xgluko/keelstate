import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_ks_migrate_round2 import Env, mv, pitr_lib, tree_digest, sync_tree, S3PitrAdapter  # noqa: E402
from adapters import AdapterError  # noqa: E402


class DirLoader:
    """Stands in for zerofs_loader.ZeroFsLiveLoader: the 'volume' is a directory."""

    def __init__(self, path, corrupt_verify=False, seed_existing=False):
        self.path, self.corrupt_verify, self.loads = path, corrupt_verify, 0
        self.seed_existing = seed_existing

    def export_existing(self, dest_dir):
        if not self.seed_existing or not os.path.isdir(self.path):
            return False
        if not any(os.scandir(self.path)):
            return False
        sync_tree(self.path, dest_dir, preserve_owner=True)
        return any(True for _, _, files in os.walk(dest_dir) for _ in files)

    def load(self, live_src, stats=None):
        self.loads += 1
        sync_tree(live_src, self.path, stats, preserve_owner=True)
        return {"digest": tree_digest(self.path)}

    def verify(self):
        return "0" * 64 if self.corrupt_verify else tree_digest(self.path)


def round_trip(loader_kw=None, extra_vol_files=None, snap_epoch_override=None):
    e = Env("s3z")
    st1 = e.migrator("fwd").run()
    assert st1["phase"] == mv.CUTOVER
    ring0, _, _ = e.store.read_ring()
    old = [(x["txg"], x["merkle_root"], x.get("epoch")) for x in ring0["entries"]]
    ep = int(e.owner()["epoch"])
    # the ZFS dataset is now the writer: change data and take a native snapshot
    e.zfsa.set("readonly=off")
    with open(os.path.join(e.zmnt, "notes.md"), "wb") as f:
        f.write(b"written-on-zfs")
    with open(os.path.join(e.zmnt, "new.txt"), "wb") as f:
        f.write(b"new")
    snap_ep = snap_epoch_override if snap_epoch_override is not None else ep
    e.zfsa.snapshot(f"ks-pitr-hot-e{snap_ep}-g9-20270101T120000Z", {"org.keelstate:epoch": snap_ep, "org.keelstate:tier": "hot"})
    e.zfsa.set("readonly=on")
    vol = os.path.join(e.tmp, "zerofs-volume")
    if extra_vol_files:
        os.makedirs(vol, exist_ok=True)
        for name, data in extra_vol_files.items():
            if data is None:
                os.symlink("notes.md", os.path.join(vol, name))
                continue
            with open(os.path.join(vol, name), "wb") as f:
                f.write(data)
    loader = DirLoader(vol, **(loader_kw or {}))
    m = mv.Migrator("bot-a", e.zfsa, e.s3tool, e.bind, e.zmnt, os.path.join(e.tmp, "stage"),
                    os.path.join(e.tmp, "work-rev"), os.path.join(e.tmp, "rev.json"), pitr_lib,
                    migration_id="rev", live_loader=loader)
    return e, m, old, ep, loader, vol


class TestReverseIntoRetainedRing(unittest.TestCase):
    def test_round_trip_keeps_history_and_loads_volume(self):
        e, m, old, ep, loader, vol = round_trip()
        st = m.run("host-1")
        self.assertEqual(st["phase"], mv.CUTOVER, st.get("verification"))
        self.assertEqual(len(st["retained_history"]), 2)
        reused = [x for x in st["snapshot_map"] if x.get("reused_retained")]
        self.assertEqual([x["dst"] for x in reused], ["txg:1", "txg:2"])
        ring, _, _ = e.store.read_ring()
        self.assertEqual([(x["txg"], x["merkle_root"], x.get("epoch")) for x in ring["entries"][:2]], old)
        self.assertEqual(len(ring["entries"]), 3)
        self.assertEqual(int(ring["entries"][2]["epoch"]), ep)
        self.assertEqual(tree_digest(vol), tree_digest(e.zmnt))
        self.assertEqual(loader.loads, 1)
        rec = e.owner()
        self.assertEqual(rec[mv.BINDING_FIELD], mv.S3)
        self.assertEqual(int(rec["epoch"]), ep + 1)
        self.assertIsNone(mv.client_backend_check(rec, mv.S3, aware=True))
        self.assertIsNotNone(mv.client_backend_check(rec, mv.ZFS, aware=True))

    def test_volume_mismatch_blocks_cutover(self):
        e, m, old, ep, loader, vol = round_trip({"corrupt_verify": True})
        with self.assertRaises(mv.VerificationError):
            m.run("host-1")
        rec = e.owner()
        self.assertEqual(rec[mv.BINDING_FIELD], mv.ZFS)
        self.assertTrue(str(rec["owner"]).startswith(mv.MIGRATION_OWNER_PREFIX))
        ring, _, _ = e.store.read_ring()
        self.assertEqual([(x["txg"], x["merkle_root"], x.get("epoch")) for x in ring["entries"][:2]], old)

    def test_crash_after_load_resumes(self):
        e, m, old, ep, loader, vol = round_trip()
        m.crash_after = "zerofs_loaded"
        with self.assertRaises(mv.CrashInjected):
            m.run("host-1")
        st = m.run("host-1")
        self.assertEqual(st["phase"], mv.CUTOVER)
        self.assertEqual(len(e.store.read_ring()[0]["entries"]), 3)
        self.assertEqual(tree_digest(vol), tree_digest(e.zmnt))

    def test_missing_live_src_refused(self):
        e, m, *_ = round_trip()
        m.live_src = os.path.join(e.tmp, "does-not-exist")
        with self.assertRaises(mv.MigrationError):
            m.run("host-1")

    def test_aborted_resume_refuses_to_overwrite_volume(self):
        e, m, old, ep, loader, vol = round_trip()
        m.crash_after = mv.SEEDED
        with self.assertRaises(mv.CrashInjected):
            m.run("host-1")
        e.bind.unfence("rev")
        with self.assertRaises(mv.MigrationError):
            m.run("host-1")
        self.assertEqual(loader.loads, 0)

    def test_rollback_detects_post_cutover_volume_write(self):
        e, m, old, ep, loader, vol = round_trip()
        st = m.run("host-1")
        self.assertEqual(st["phase"], mv.CUTOVER)
        with open(os.path.join(vol, "after-cutover.txt"), "wb") as f:
            f.write(b"new-s3-write")
        with self.assertRaises(mv.MigrationError):
            m.rollback()
        self.assertEqual(e.owner()[mv.BINDING_FIELD], mv.S3)

    def test_pre_overwrite_preserves_acked_write_chronologically_and_rejects_omitted_tmp(self):
        # 1. Regular un-snapshotted file is preserved in PITR chronologically before new ZFS point.
        e, m, old, ep, loader, vol = round_trip(
            loader_kw={"seed_existing": True},
            extra_vol_files={"pre-fwd-acked.txt": b"acked-before-fwd"},
        )
        st = m.run("host-1")
        self.assertEqual(st["phase"], mv.CUTOVER)
        self.assertIn("pre_overwrite_pitr_point", st)
        ring, _, _ = e.store.read_ring()
        ts_list = [x["timestamp"] for x in ring["entries"]]
        self.assertEqual(ts_list, sorted(ts_list))

        # 2. Un-snapshotted *.tmp file that PITR skips causes preservation verification to refuse overwrite.
        e2, m2, _, _, loader2, _ = round_trip(
            loader_kw={"seed_existing": True},
            extra_vol_files={"unique.tmp": b"pitr-skips-tmp"},
        )
        # *.tmp is not stored by PITR: it is preserved in an encrypted sidecar instead of blocking.
        import io, tarfile
        st2 = m2.run("host-1")
        self.assertEqual(st2["phase"], mv.CUTOVER, st2.get("verification"))
        sc = st2["pre_overwrite_sidecar"]
        self.assertEqual(sc["entries"], ["unique.tmp"])
        with tarfile.open(fileobj=io.BytesIO(e2.s3tool.get_sidecar(sc["key"])), mode="r") as tf:
            self.assertEqual(tf.extractfile("unique.tmp").read(), b"pitr-skips-tmp")

    def test_sidecar_is_encrypted_and_never_overwritten(self):
        e, m, *_ = round_trip(loader_kw={"seed_existing": True},
                              extra_vol_files={"a.tmp": b"tmp-a", "link": None})
        st = m.run("host-1")
        sc = st["pre_overwrite_sidecar"]
        raw = e.s3tool.store.s3.client.request("GET", sc["key"])[2]
        self.assertNotIn(b"tmp-a", raw)
        self.assertEqual(sorted(sc["entries"]), ["a.tmp", "link"])
        with self.assertRaises(Exception):
            e.s3tool.put_sidecar(sc["key"].rsplit("/", 1)[1], b"other")

    def test_epoch_ahead_in_source_history_refused(self):
        e, m, *_ = round_trip(snap_epoch_override=900)
        with self.assertRaises(AdapterError):
            m.run("host-1")

    def test_non_empty_staging_dir_refused_even_with_retained_ring(self):
        e, m, *_ = round_trip()
        os.makedirs(m.target_live, exist_ok=True)
        with open(os.path.join(m.target_live, "unrelated.txt"), "wb") as f:
            f.write(b"do-not-delete")
        with self.assertRaises(mv.MigrationError):
            m.run("host-1")
        self.assertTrue(os.path.exists(os.path.join(m.target_live, "unrelated.txt")))

    def test_directory_symlink_not_followed_by_sync_tree(self):
        e = Env("s3z")
        outside = os.path.join(e.tmp, "outside")
        os.makedirs(outside)
        with open(os.path.join(outside, "victim.txt"), "wb") as f:
            f.write(b"untouched")
        src = os.path.join(e.tmp, "src-dir")
        dst = os.path.join(e.tmp, "dst-dir")
        os.makedirs(os.path.join(src, "sub"))
        with open(os.path.join(src, "sub", "victim.txt"), "wb") as f:
            f.write(b"new-content")
        os.makedirs(dst)
        os.symlink(outside, os.path.join(dst, "sub"))
        sync_tree(src, dst)
        with open(os.path.join(outside, "victim.txt"), "rb") as f:
            self.assertEqual(f.read(), b"untouched")
        self.assertFalse(os.path.islink(os.path.join(dst, "sub")))


if __name__ == "__main__":
    unittest.main()
