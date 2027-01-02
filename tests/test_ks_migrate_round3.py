import sys as _sys, os as _os
_sys.path.insert(0, _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "..", "tools", "ks_migrate"))
import os, sys, unittest
from types import SimpleNamespace
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lib"))
import grailctl_cli as cli
from backends import zfs

class T(unittest.TestCase):
    def test_binding(self):
        c = cli._check_ks_backend_record
        c(None, "s3_zerofs", "d", "promote")
        c({"owner": "h", "epoch": 1}, "zfs", "d", "promote")
        c({"owner": "h", "ks_backend": "zfs"}, "zfs", "d", "promote")
        with self.assertRaises(cli.GrailError) as e:
            c({"owner": "h", "ks_backend": "zfs"}, "s3_zerofs", "d", "promote")
        self.assertEqual(e.exception.reason, "backend_mismatch")
        with self.assertRaises(cli.GrailError) as e:
            c({"owner": "ks-migration:m1"}, "s3_zerofs", "d", "snapshot")
        self.assertEqual(e.exception.reason, "migration_in_progress")

    def src_list(self, ts):
        def run(argv, check=True):
            cols = argv[argv.index("-o") + 1].split(",")
            vals = {"name": "p/bots/d@ks-pitr-hot-e1-g1-20261201T000000Z", "creation": "1798896454",
                    "used": "1", "referenced": "1", "guid": "9", "clones": "-", "org.keelstate:src_timestamp": ts}
            return SimpleNamespace(returncode=0, stdout="\t".join(vals.get(c, "-") for c in cols) + "\n", stderr="")
        st = SimpleNamespace(dataset_path=lambda d: "p/bots/d", dataset_exists=lambda d: True)
        fake = SimpleNamespace(storage=st, dataset="d", runner=SimpleNamespace(run=run))
        return zfs.ZfsPitrBackend._list_raw_snapshots(fake)

    def test_src_timestamp(self):
        a = self.src_list("2026-12-01T00:00:00Z")[0]
        self.assertEqual(a["created_at"], "2026-12-01T00:00:00Z")
        b = self.src_list("-")[0]
        self.assertEqual(b["created_epoch"], 1798896454)
        c = self.src_list("garbage")[0]
        self.assertEqual(c["created_epoch"], 1798896454)

if __name__ == "__main__":
    unittest.main()
