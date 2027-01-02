"""Merge-back must not treat standby symlinks as deletions of live files."""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

FLEET = Path(__file__).resolve().parents[1] / "fleet"


class MergeBackSymlinks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="ks-merge-symlinks-")
        t = Path(self.tmp.name)
        self.stage = t / "stage"
        self.standby = self.stage / "current" / "ws"
        self.live = t / "live" / "ws"
        self.standby.mkdir(parents=True)
        self.live.mkdir(parents=True)
        self.files = {"anchor.txt": b"anchor", "g.txt": b"base", "dir/child.txt": b"child", "deleted.txt": b"deleted"}
        for rel, data in self.files.items():
            for base in (self.standby, self.live):
                p = base / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(data)
        (self.stage / ".grail-receipt.json").write_text(json.dumps({
            "dataset_id": "a", "generation_id": "g1", "sqlite_dbs": [],
            "files": [{"rel_path": "ws/" + rel, "sha256": hashlib.sha256(data).hexdigest()}
                      for rel, data in self.files.items()],
        }))
        (self.stage / ".grail-current.json").write_text(json.dumps({"dataset_id": "a", "generation_id": "g1"}))
        (self.stage / "pull-back-summary.json").write_text(json.dumps({"ok": True, "dataset": "a"}))
        self.manifest = t / "manifest.json"
        self.manifest.write_text(json.dumps({"datasets": [{"dataset_id": "a", "sources": [
            {"path": str(self.live), "dest_rel": "ws"}]}]}))

    def tearDown(self):
        self.tmp.cleanup()

    def run_merge(self, *args):
        env = {k: v for k, v in os.environ.items() if k != "GRAIL_BUNDLE"}
        r = subprocess.run([sys.executable, str(FLEET / "keelstate-merge-back.py"), "--dataset", "a",
                            "--stage-dir", str(self.stage), "--manifest", str(self.manifest), *args],
                           capture_output=True, text=True, timeout=60, env=env)
        return r.returncode, json.loads(r.stdout)

    def test_file_and_directory_symlinks_are_conflicts(self):
        (self.standby / "g.txt").unlink()
        os.symlink("anchor.txt", self.standby / "g.txt")
        (self.standby / "dir" / "child.txt").unlink()
        (self.standby / "dir").rmdir()
        os.symlink(".", self.standby / "dir")

        rc, out = self.run_merge()
        self.assertEqual(rc, 2, out)
        self.assertEqual(out["non_conflicting"]["delete"], 0, out)
        conflicts = {c["rel"]: c["reason"] for c in out["conflicts"]}
        for rel in ("ws/g.txt", "ws/dir", "ws/dir/child.txt"):
            self.assertEqual(conflicts.get(rel), "standby_symlink_unsupported", out)

        rc, out = self.run_merge("--apply")
        self.assertNotEqual(rc, 0, out)
        self.assertEqual((self.live / "g.txt").read_bytes(), b"base")
        self.assertEqual((self.live / "dir" / "child.txt").read_bytes(), b"child")

        rc, out = self.run_merge("--apply", "--partial-apply")
        self.assertEqual((self.live / "g.txt").read_bytes(), b"base", out)
        self.assertEqual((self.live / "dir" / "child.txt").read_bytes(), b"child", out)

    def test_real_deletion_still_propagates(self):
        (self.standby / "deleted.txt").unlink()
        rc, out = self.run_merge()
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["non_conflicting"]["delete"], 1, out)
        rc, out = self.run_merge("--apply")
        self.assertEqual(rc, 0, out)
        self.assertFalse((self.live / "deleted.txt").exists())
        self.assertTrue((self.live / "g.txt").exists())


if __name__ == "__main__":
    unittest.main()
