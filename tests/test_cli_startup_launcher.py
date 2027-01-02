"""bin/grailctl launcher: cacheable implementation, same behavior as the implementation itself."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class LauncherTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-launcher-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        (self.tmp / "bin").mkdir()
        (self.tmp / "lib").mkdir()
        for rel in ("bin/grailctl", "bin/keelstate", "lib/grailctl_cli.py"):
            shutil.copy2(ROOT / rel, self.tmp / rel)
        for lib in (ROOT / "lib").glob("*.py"):
            shutil.copy2(lib, self.tmp / "lib" / lib.name)

    def run_cli(self, entry, *args, **env):
        e = dict(os.environ, **env)
        return subprocess.run([sys.executable, "-S", str(self.tmp / entry), *args],
                              capture_output=True, text=True, env=e, timeout=60)

    def caches(self):
        return sorted(p.name for p in (self.tmp / "lib" / "__pycache__").glob("grailctl_cli*"))

    def test_direct_run_writes_and_reuses_implementation_cache(self):
        first = self.run_cli("bin/grailctl", "--help")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertTrue(self.caches(), "direct grailctl run did not cache lib/grailctl_cli.py")
        second = self.run_cli("bin/grailctl", "--help", PYTHONDONTWRITEBYTECODE="1")
        self.assertEqual((second.returncode, second.stdout), (0, first.stdout))

    def test_corrupt_cache_falls_back_to_source(self):
        good = self.run_cli("bin/grailctl", "--help")
        cache = next((self.tmp / "lib" / "__pycache__").glob("grailctl_cli.*.pyc"))
        cache.write_bytes(cache.read_bytes()[:40])
        for entry in ("bin/grailctl", "bin/keelstate"):
            r = self.run_cli(entry, "--help")
            self.assertEqual((r.returncode, r.stdout), (0, good.stdout), entry)
        bad = self.run_cli("bin/grailctl", "bogus")
        self.assertEqual(bad.returncode, 2)

    def test_missing_implementation_reports_json_and_exit_6(self):
        (self.tmp / "lib" / "grailctl_cli.py").unlink()
        r = self.run_cli("bin/grailctl", "status")
        self.assertEqual(r.returncode, 6)
        payload = json.loads(r.stdout)
        self.assertEqual((payload["ok"], payload["exit_code"]), (False, 6))

    def test_launcher_keeps_grailctl_file_identity(self):
        from importlib.machinery import SourceFileLoader
        from importlib.util import module_from_spec, spec_from_loader
        loader = SourceFileLoader("grailctl_launcher_test", str(self.tmp / "bin" / "grailctl"))
        module = module_from_spec(spec_from_loader(loader.name, loader))
        loader.exec_module(module)
        self.assertEqual(Path(module.__file__).resolve(), (self.tmp / "bin" / "grailctl").resolve())
        self.assertEqual(Path(module.SCRIPT_DIR).resolve(), (self.tmp / "bin").resolve())
        self.assertTrue(callable(module.main))


if __name__ == "__main__":
    unittest.main()
