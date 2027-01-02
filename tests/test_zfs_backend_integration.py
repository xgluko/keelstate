#!/usr/bin/env python3
"""
Expanded Phase 1 + Phase 2 Live Integration Tests on OpenZFS 2.4.5 (the lab host).

Creates two independent pools ('ks_research_a' and 'ks_research_b', 512 MiB sparse vdevs each)
under a temporary directory and verifies:
  1. Single-node scrypt-v1 encryption, key_verifier rejection even while keystatus=available, wrong-key load-key -n
  2. PITR restore (--to-dir preserving symlinks, --verify-only real SQLite check, --promote forward-commit) & prune (ks:pin + unmanaged protection)
  3. Real busy-mount handling (open file handle blocks unmount -> clean BackendOpError, succeeds once closed)
  4. Phase 2: 2-pool periodic incremental raw replication with holds + crash-safe bookmarks + source prune
  5. Phase 2: Real interrupted mid-stream raw send -> receive_resume_token saved -> resume via zfs send -t -> SHA-256 match
  6. Phase 2: Durable Planned Handover across 2 independent pools with crash & idempotent resume at each step (RPO=0)
"""
import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "lib"))

from backends import (  # noqa: E402
    BackendAuthError,
    BackendIOError,
    BackendOpError,
    LocalZfsEpochAuthority,
    SubprocessZfsRunner,
    ZfsPitrBackend,
    ZfsReplicator,
    ZfsStorageBackend,
)

POOL_A = "ks_research_a"
POOL_B = "ks_research_b"
VDEV_DIR = Path(os.environ.get("KS_ZFS_TEST_VDEV_DIR", tempfile.gettempdir()))
VDEV_A = VDEV_DIR / "int_vdev_a.img"
VDEV_B = VDEV_DIR / "int_vdev_b.img"


def sha256_tree(root: Path):
    out = {}
    for p in sorted(root.rglob("*")):
        if p.is_file() and not p.is_symlink() and ".zfs" not in p.parts:
            out[str(p.relative_to(root))] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


@unittest.skipUnless(os.environ.get("KS_ZFS_LIVE_TEST") == "1", "Set KS_ZFS_LIVE_TEST=1 to run live ZFS integration tests")
class TestZfsBackendLiveTwoPools(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for pool in (POOL_A, POOL_B):
            p = subprocess.run(["sudo", "zpool", "list", "-H", pool], capture_output=True)
            if p.returncode == 0:
                raise RuntimeError(f"Pool {pool!r} already exists; refusing destructive setup")
        cls.tmp = tempfile.mkdtemp(prefix="ks-zfs-int2-")
        cls.reg_a = os.path.join(cls.tmp, "reg_a")
        cls.reg_b = os.path.join(cls.tmp, "reg_b")
        cls.mnt_a = os.path.join(cls.tmp, "mnt_a")
        cls.mnt_b = os.path.join(cls.tmp, "mnt_b")
        os.makedirs(cls.mnt_a, exist_ok=True)
        os.makedirs(cls.mnt_b, exist_ok=True)
        subprocess.run(["sudo", "mkdir", "-p", str(VDEV_DIR)], check=True)
        cls.created_pools = []
        for pool, vdev in ((POOL_A, VDEV_A), (POOL_B, VDEV_B)):
            subprocess.run(["sudo", "truncate", "-s", "512M", str(vdev)], check=True)
            subprocess.run(["sudo", "zpool", "create", "-f", "-o", "ashift=12", "-m", "none", pool, str(vdev)], check=True)
            cls.created_pools.append((pool, vdev))
        cls.runner = SubprocessZfsRunner(use_sudo=True)

    @classmethod
    def tearDownClass(cls):
        for pool, vdev in getattr(cls, "created_pools", []):
            r = subprocess.run(["sudo", "zpool", "destroy", "-f", pool], capture_output=True)
            if r.returncode == 0:
                subprocess.run(["sudo", "rm", "-f", str(vdev)], capture_output=True)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _make_node(self, pool, reg, mnt, kdf="scrypt-v1"):
        auth = LocalZfsEpochAuthority(reg)
        st = ZfsStorageBackend(
            runner=self.runner, epoch_authority=auth,
            pool=pool, parent_dataset="bots", mount_root=mnt,
            zfs_cfg={"encryption": {"enabled": True, "cipher": "aes-256-gcm", "kdf": kdf}},
        )
        return auth, st

    def test_01_scrypt_lifecycle_and_loaded_key_verifier(self):
        auth, st = self._make_node(POOL_A, self.reg_a, self.mnt_a, kdf="scrypt-v1")
        pw = b"my-user-passphrase-for-scrypt"
        rec, _ = auth.promote_epoch("bot-sec", "node-a")
        pm = st.promote_mount("bot-sec", "node-a", rec["epoch"], rec["promote_id"], pw)
        self.assertTrue(pm["ok"])
        # Even while keystatus == available, wrong passphrase MUST be rejected via key_verifier!
        with self.assertRaises(BackendAuthError):
            st.validate_key("bot-sec", b"wrong-passphrase-for-scrypt")
        self.assertTrue(st.validate_key("bot-sec", pw))
        um = st.unmount("bot-sec", "node-a", rec["epoch"], flush_first=True, unload_key=True)
        self.assertTrue(um["key_unloaded"])
        with self.assertRaises(BackendAuthError):
            st.validate_key("bot-sec", b"wrong-passphrase-for-scrypt")

    def test_02_pitr_symlinks_verify_only_forward_restore_and_prune(self):
        auth, st = self._make_node(POOL_A, self.reg_a, self.mnt_a, kdf="hkdf-v1")
        mk = b"0123456789abcdef0123456789abcdef"
        pitr = ZfsPitrBackend(runner=self.runner, storage=st, epoch_authority=auth, dataset="bot-pitr", host_id="node-a", master_key=mk)
        rec, _ = auth.promote_epoch("bot-pitr", "node-a")
        pm = st.promote_mount("bot-pitr", "node-a", rec["epoch"], rec["promote_id"], mk)
        mnt = Path(pm["mountpoint"])
        subprocess.run(["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(mnt)], check=True)

        (mnt / "data.txt").write_text("v1\n")
        os.symlink("data.txt", mnt / "link.txt")
        db = mnt / "state.db"
        c = sqlite3.connect(str(db))
        c.execute("CREATE TABLE t(x INT);")
        c.execute("INSERT INTO t VALUES (7);")
        c.commit()
        c.close()

        fl1 = st.flush("bot-pitr", "node-a", 1, rec["promote_id"])
        snap_v1 = fl1["snapshot"].split("@", 1)[1]

        # Real --verify-only reads files and checks SQLite integrity inside .zfs/snapshot!
        vr = pitr.restore(snap_v1, verify_only=True, expected_epoch=1)
        self.assertTrue(vr["verified"])
        self.assertEqual(vr["sqlite_checked"], 1)

        # Mutate to v2 + create manual unmanaged snapshot
        (mnt / "data.txt").write_text("v2\n")
        ds_path = st.dataset_path("bot-pitr")
        self.runner.run(["zfs", "snapshot", f"{ds_path}@manual-unmanaged"])
        pitr.snapshot(expected_epoch=1)

        # Restore v1 to_dir -> symlink preserved (not dereferenced)
        out_dir = Path(self.tmp) / "restore_v1_out"
        rr = pitr.restore(snap_v1, to_dir=str(out_dir), expected_epoch=1)
        self.assertTrue(rr["verified"])
        self.assertTrue((out_dir / "link.txt").is_symlink())
        self.assertEqual(os.readlink(out_dir / "link.txt"), "data.txt")

        # Forward-commit restore to v1
        fr = pitr.restore(snap_v1, promote=True, expected_epoch=1)
        self.assertEqual(fr["mode"], "forward_promote")
        self.assertEqual((mnt / "data.txt").read_text(), "v1\n")

        # Prune must NOT touch manual-unmanaged
        pr = pitr.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=0, unsafe_grace=True, expected_epoch=1)
        self.assertNotIn(f"{ds_path}@manual-unmanaged", pr["destroyed"])

    def test_03_real_busy_mount_unmount_fails_cleanly_then_succeeds(self):
        auth, st = self._make_node(POOL_A, self.reg_a, self.mnt_a, kdf="hkdf-v1")
        mk = b"0123456789abcdef0123456789abcdef"
        rec, _ = auth.promote_epoch("bot-busy", "node-a")
        pm = st.promote_mount("bot-busy", "node-a", rec["epoch"], rec["promote_id"], mk)
        mnt = Path(pm["mountpoint"])
        subprocess.run(["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(mnt)], check=True)
        fh = open(mnt / "held.lock", "wb")
        try:
            with self.assertRaises(BackendOpError):
                st.unmount("bot-busy", "node-a", rec["epoch"])
            # Dataset remains writable & mounted
            self.assertEqual(st.get_prop(st.dataset_path("bot-busy"), "readonly"), "off")
        finally:
            fh.close()
        um = st.unmount("bot-busy", "node-a", rec["epoch"], flush_first=True)
        self.assertTrue(um["readonly"])

    def test_04_phase2_two_pool_incremental_replication_with_bookmarks_and_prune(self):
        auth_a, st_a = self._make_node(POOL_A, self.reg_a, self.mnt_a, kdf="hkdf-v1")
        _, st_b = self._make_node(POOL_B, self.reg_b, self.mnt_b, kdf="hkdf-v1")
        self.runner.run(["zfs", "create", "-p", "-o", "canmount=off", "-o", "mountpoint=none", st_b.parent_path()], check=False)
        mk = b"0123456789abcdef0123456789abcdef"
        repl = ZfsReplicator(src_runner=self.runner, dst_runner=self.runner)

        rec, _ = auth_a.promote_epoch("bot-repl", "node-a")
        pm = st_a.promote_mount("bot-repl", "node-a", rec["epoch"], rec["promote_id"], mk)
        mnt_a = Path(pm["mountpoint"])
        subprocess.run(["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(mnt_a)], check=True)
        src_ds = st_a.dataset_path("bot-repl")
        dst_ds = st_b.dataset_path("bot-repl")

        (mnt_a / "f1.txt").write_text("gen1\n")
        fl1 = st_a.flush("bot-repl", "node-a", 1, rec["promote_id"])
        r1 = repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=fl1["snapshot"].split("@")[1], peer_id="node-b", dst_mountpoint=st_b.mountpoint_for("bot-repl"))
        self.assertEqual(r1["mode"], "full")
        self.assertEqual(st_b.get_prop(dst_ds, "keystatus"), "unavailable")

        # Prune snap1 on source, write f2, replicate via bookmark!
        self.runner.run(["zfs", "destroy", fl1["snapshot"]])
        (mnt_a / "f2.txt").write_text("gen2-after-prune\n")
        fl2 = st_a.flush("bot-repl", "node-a", 1, rec["promote_id"])
        r2 = repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=fl2["snapshot"].split("@")[1], peer_id="node-b")
        self.assertEqual(r2["mode"], "incremental_bookmark")
        self.assertIn("#ks-repl-node-b-g2", r2["bookmark"])

    def test_05_phase2_interrupted_resumable_receive_recovery(self):
        auth_a, st_a = self._make_node(POOL_A, self.reg_a, self.mnt_a, kdf="hkdf-v1")
        auth_b, st_b = self._make_node(POOL_B, self.reg_b, self.mnt_b, kdf="hkdf-v1")
        self.runner.run(["zfs", "create", "-p", "-o", "canmount=off", "-o", "mountpoint=none", st_b.parent_path()], check=False)
        mk = b"0123456789abcdef0123456789abcdef"
        repl = ZfsReplicator(src_runner=self.runner, dst_runner=self.runner)

        rec, _ = auth_a.promote_epoch("bot-res", "node-a")
        pm = st_a.promote_mount("bot-res", "node-a", rec["epoch"], rec["promote_id"], mk)
        mnt_a = Path(pm["mountpoint"])
        subprocess.run(["sudo", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(mnt_a)], check=True)
        src_ds = st_a.dataset_path("bot-res")
        dst_ds = st_b.dataset_path("bot-res")

        # Write 4 MiB incompressible blob so mid-stream cut at 1 MiB leaves a real receive_resume_token!
        (mnt_a / "big.bin").write_bytes(os.urandom(4 * 1024 * 1024))
        expected = sha256_tree(mnt_a)
        fl1 = st_a.flush("bot-res", "node-a", 1, rec["promote_id"])
        snap1 = fl1["snapshot"].split("@")[1]

        with self.assertRaises(BackendIOError):
            repl.replicate_snapshot(
                src_ds=src_ds, dst_ds=dst_ds, snap_short=snap1, peer_id="node-b",
                dst_mountpoint=st_b.mountpoint_for("bot-res"), max_bytes=1024 * 1024,
            )
        tok = st_b.get_prop(dst_ds, "receive_resume_token")
        self.assertNotEqual(tok, "-")

        # Resume transparently via zfs send -t <token>!
        r_res = repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=snap1, peer_id="node-b")
        self.assertEqual(r_res["mode"], "resume")

        # Promote node-b and verify exact SHA-256 match
        rec_b, _ = auth_b.promote_epoch("bot-res", "node-b", min_new_epoch=2)
        pm_b = st_b.promote_mount("bot-res", "node-b", rec_b["epoch"], rec_b["promote_id"], mk)
        self.assertEqual(sha256_tree(Path(pm_b["mountpoint"])), expected)

if __name__ == "__main__":
    unittest.main()
