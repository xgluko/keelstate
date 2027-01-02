
import os, sys, tempfile, unittest
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_zfs_backend_unit import FakeZfsRunner  # noqa: E402
from backends.zfs import ZfsStorageBackend, LocalZfsEpochAuthority, SNAP_NAME_RE  # noqa: E402


class DupRunner(FakeZfsRunner):
    """Real ZFS refuses to create a snapshot whose name already exists."""
    def run(self, cmd, **kw):
        argv = list(cmd)
        if len(argv) > 1 and argv[1] == "snapshot" and argv[-1] in self.snapshots:
            class R:
                returncode = 1
                stdout = ""
                stderr = f"cannot create snapshot '{argv[-1]}': dataset already exists"
            if kw.get("check", True):
                raise RuntimeError(R.stderr)
            return R()
        return super().run(cmd, **kw)


class TestUniqueSnapshotNames(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-zfs-snap-")
        self.runner = DupRunner(pool="ks_unit")
        self.auth = LocalZfsEpochAuthority(os.path.join(self.tmp, "reg"))
        self.storage = ZfsStorageBackend(
            runner=self.runner, epoch_authority=self.auth, pool="ks_unit", parent_dataset="bots",
            mount_root=os.path.join(self.tmp, "mnt"),
            zfs_cfg={"encryption": {"enabled": False}},
        )

    def test_collision_gets_suffix(self):
        self.storage.ensure_dataset("bot-a", None)
        ds = self.storage.dataset_path("bot-a")
        base = f"{ds}@ks-pitr-hot-e1-g3-20270102T175443Z"
        n1 = self.storage._create_snapshot_unique(base, ["-o", "org.keelstate:tier=hot"])
        n2 = self.storage._create_snapshot_unique(base, ["-o", "org.keelstate:tier=hot"])
        n3 = self.storage._create_snapshot_unique(base, ["-o", "org.keelstate:tier=hot"])
        self.assertEqual(n1, base)
        self.assertEqual(n2, base + "-r2")
        self.assertEqual(n3, base + "-r3")
        for n in (n1, n2, n3):
            self.assertRegex(n.split("@", 1)[1], SNAP_NAME_RE)
        self.assertEqual(self.runner.snapshots[n2].get("org.keelstate:tier"), "hot")

    def test_other_errors_still_fail(self):
        with self.assertRaises(Exception):
            self.storage._create_snapshot_unique("ks_unit/bots/missing@ks-pitr-hot-e1-g1-20270102T000000Z", [])


if __name__ == "__main__":
    unittest.main()
