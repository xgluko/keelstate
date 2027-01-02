"""migrate export must not delete a replica file whose source became a symlink."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

MIGRATE = Path(__file__).resolve().parents[1] / "fleet" / "keelstate-migrate.py"


class SymlinkReplacement(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-migrate-symlink-"))
        self.src = self.tmp / "src"
        self.src.mkdir()
        (self.src / "one.txt").write_text("one")
        (self.src / "two.txt").write_text("two")
        (self.tmp / "tgt" / "a" / "data").mkdir(parents=True)
        self.manifest = self.tmp / "manifest.json"
        self.manifest.write_text(json.dumps({"datasets": [{"dataset_id": "a", "sources": [
            {"path": str(self.src), "dest_rel": "ws"}]}]}))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def export(self):
        e = {k: v for k, v in os.environ.items() if k != "GRAIL_BUNDLE"}
        e.update({"GRAIL_EXPORT_JOURNAL_DIR": str(self.tmp / "j"), "GRAIL_FLUSH_PENDING_DIR": str(self.tmp / "fp")})
        r = subprocess.run([sys.executable, str(MIGRATE), "export", "--manifest", str(self.manifest),
                            "--target-root", str(self.tmp / "tgt"), "--allow-local-dir"],
                           env=e, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        return json.loads(r.stdout)

    def replica(self, name):
        return self.tmp / "tgt" / "a" / "data" / "current" / "ws" / name

    def test_file_replaced_by_symlink_keeps_last_replica(self):
        self.export()
        (self.src / "two.txt").unlink()
        os.symlink("one.txt", self.src / "two.txt")
        out = self.export()
        self.assertEqual(out["files_deleted"], 0)
        self.assertEqual(self.replica("two.txt").read_text(), "two")

    def test_directory_replaced_by_symlink_keeps_children_in_successive_exports(self):
        (self.src / "dir").mkdir()
        (self.src / "dir" / "child.txt").write_text("child")
        self.export()
        (self.src / "dir" / "child.txt").unlink()
        (self.src / "dir").rmdir()
        os.symlink(".", self.src / "dir")
        for _ in range(2):
            out = self.export()
            self.assertEqual(out["files_deleted"], 0)
            self.assertEqual(self.replica("dir/child.txt").read_text(), "child")
        (self.src / "dir").unlink()
        out = self.export()
        self.assertEqual(out["files_deleted"], 1)
        self.assertFalse(self.replica("dir/child.txt").exists())

    def test_real_deletion_still_propagates(self):
        self.export()
        (self.src / "two.txt").unlink()
        out = self.export()
        self.assertEqual(out["files_deleted"], 1)
        self.assertFalse(self.replica("two.txt").exists())


if __name__ == "__main__":
    unittest.main()
