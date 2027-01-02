"""Sandbox tests: sync-daemon pid checks must not trust reused pids or lookalike processes."""
import os
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

FLEET = Path(__file__).resolve().parents[1] / "fleet"
FAKE_WATCH = "#!/usr/bin/env python3\nimport time\nwhile True:\n    time.sleep(5)\n"


class DaemonPidIdentity(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-daemon-pid-"))
        self.fleet = self.tmp / "fleet"
        shutil.copytree(FLEET, self.fleet)
        (self.fleet / "keelstate-watch-sync.py").write_text(FAKE_WATCH)
        (self.tmp / "state").mkdir()
        (self.tmp / "cfg").mkdir()
        (self.tmp / "cfg" / "config.json").write_text('{"mount_root": "%s"}' % (self.tmp / "mnt"))
        (self.tmp / "cfg" / "manifest.json").write_text('{"datasets": []}')
        self.procs = []

    def tearDown(self):
        self.daemon("stop")
        for p in self.procs:
            if p.poll() is None:
                p.kill()
            p.wait()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def env(self):
        e = dict(os.environ)
        for k in ("GRAIL_BUNDLE",):
            e.pop(k, None)
        e.update({"KEELSTATE_STATE_DIR": str(self.tmp / "state"), "KEELSTATE_CONFIG": str(self.tmp / "cfg" / "config.json"),
                  "KEELSTATE_MANIFEST": str(self.tmp / "cfg" / "manifest.json"), "KEELSTATE_CONFIG_DIR": str(self.tmp / "cfg"),
                  "KEELSTATE_CTL": "/bin/true"})
        return e

    def daemon(self, *args):
        return subprocess.run(["bash", str(self.fleet / "keelstate-sync-daemon.sh"), *args], env=self.env(),
                              capture_output=True, text=True, timeout=30)

    def spawn(self, *argv):
        p = subprocess.Popen(list(argv), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.procs.append(p)
        time.sleep(0.3)
        return p

    def test_start_status_stop_roundtrip(self):
        r = self.daemon("start")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.daemon("status").returncode, 0)
        self.daemon("stop")
        time.sleep(0.5)
        self.assertNotEqual(self.daemon("status").returncode, 0)

    def test_stop_does_not_kill_reused_supervisor_pid(self):
        victim = self.spawn("sleep", "300")
        (self.tmp / "state" / "watch-sync-supervisor.pid").write_text(str(victim.pid))
        st = self.daemon("status")
        self.assertIn("supervisor=none", st.stdout)
        self.daemon("stop")
        time.sleep(0.3)
        self.assertIsNone(victim.poll(), "stop killed an unrelated process from a stale pid file")

    def test_lookalike_process_is_not_the_daemon(self):
        watch = str(self.fleet / "keelstate-watch-sync.py")
        look = self.spawn("bash", "-c", 'exec -a "tail -f $0 --mode watch" sleep 300', watch)
        self.daemon("stop")
        time.sleep(0.3)
        self.assertIsNone(look.poll(), "stop killed a lookalike process")
        r = self.daemon("start")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertTrue(r.stdout.startswith("started:"), r.stdout)


if __name__ == "__main__":
    unittest.main()
