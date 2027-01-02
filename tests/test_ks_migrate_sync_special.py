"""sync_tree keeps hard links and fills read-only directories; ZeroFS children get the parent-death signal without a /tmp wrapper."""
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "ks_migrate"))
from adapters import sync_tree  # noqa: E402


class SyncTreeSpecial(unittest.TestCase):
    def test_hardlinks_and_readonly_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = os.path.join(tmp, "src"), os.path.join(tmp, "dst")
            os.makedirs(os.path.join(src, "ro"))
            with open(os.path.join(src, "a"), "w") as f:
                f.write("hard")
            os.link(os.path.join(src, "a"), os.path.join(src, "b"))
            with open(os.path.join(src, "ro", "f"), "w") as f:
                f.write("ro")
            os.symlink("/etc/hostname", os.path.join(src, "abs"))
            os.symlink("../../out", os.path.join(src, "rel"))
            os.chmod(os.path.join(src, "ro"), 0o555)
            try:
                sync_tree(src, dst)
                sync_tree(src, dst)  # second pass over an existing read-only destination dir
                self.assertEqual(os.stat(os.path.join(dst, "a")).st_ino, os.stat(os.path.join(dst, "b")).st_ino)
                self.assertEqual(stat.S_IMODE(os.stat(os.path.join(dst, "ro")).st_mode), 0o555)
                self.assertEqual(os.readlink(os.path.join(dst, "abs")), "/etc/hostname")
                self.assertEqual(os.readlink(os.path.join(dst, "rel")), "../../out")
            finally:
                for d in (os.path.join(src, "ro"), os.path.join(dst, "ro")):
                    if os.path.isdir(d):
                        os.chmod(d, 0o755)


@unittest.skipUnless(sys.platform.startswith("linux"), "PR_SET_PDEATHSIG is Linux-only")
class ParentDeath(unittest.TestCase):
    def test_child_gets_sigterm_when_parent_dies_and_no_wrapper_file(self):
        import zerofs_loader as zl
        self.assertFalse(hasattr(zl, "_die_with_parent_bin"))
        code = "\n".join([
            "import os, sys, time, subprocess",
            "sys.path.insert(0, %r)" % str(ROOT / "tools" / "ks_migrate"),
            "import zerofs_loader as zl",
            "with zl._zerofs_dies_with_parent():",
            "    p = subprocess.Popen(['/bin/sh', '-c', 'exec -a zerofs sleep 30'])",
            "print(p.pid, flush=True)",
            "time.sleep(30)",
        ])
        parent = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
        child = int(parent.stdout.readline().strip())
        try:
            parent.kill()
            parent.wait(timeout=5)
            deadline = time.time() + 5
            while time.time() < deadline:
                try:
                    os.kill(child, 0)
                except ProcessLookupError:
                    break
                st = open("/proc/%d/stat" % child).read().rsplit(")", 1)[1].split()[0]
                if st == "Z":
                    break
                time.sleep(0.1)
            else:
                self.fail("zerofs child survived its parent")
        finally:
            try:
                os.kill(child, signal.SIGKILL)
            except ProcessLookupError:
                pass


if __name__ == "__main__":
    unittest.main()
