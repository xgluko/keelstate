"""CLI-path test: keelstate zfs-migrate --to zfs --execute and back to s3_zerofs, via the real CLI.

Uses rclone serve s3 as local S3, stock ZeroFS, and a test-only fake 'zfs' executable
(tests/fakes/zfs) so it runs in CI without kernel OpenZFS. Skips when rclone, ZeroFS or FUSE is missing.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "ks_migrate"))
RCLONE = shutil.which("rclone") or "/home/box/bin/rclone"
ZEROFS = next((p for p in (Path(os.environ.get("GRAIL_ZEROFS_BIN", "/nonexistent")), ROOT / "bin" / "zerofs", Path.home() / ".local/share/keelstate/bin/zerofs") if p.is_file()), None)
AK, SK = "clitestaccess", "clitestsecret01"


def _free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


@unittest.skipIf(not Path(RCLONE).is_file() or ZEROFS is None or not os.path.exists("/dev/fuse"),
                 "needs rclone, stock ZeroFS and /dev/fuse")
class CliRoundTrip(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ks-cli-mig-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        (self.tmp / "s3" / "bucket").mkdir(parents=True)
        self.port = _free_port()
        self.s3 = subprocess.Popen([RCLONE, "serve", "s3", str(self.tmp / "s3"), "--addr", f"127.0.0.1:{self.port}",
                                    "--auth-key", f"{AK},{SK}", "--quiet"], stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
        self.addCleanup(self._stop)
        time.sleep(1.5)
        self.fake_root = self.tmp / "zfsfake"
        self.fake_root.mkdir()
        bindir = self.tmp / "bin"
        bindir.mkdir()
        shutil.copy(ROOT / "tests" / "fakes" / "zfs", bindir / "zfs")
        (bindir / "zfs").chmod(0o755)
        common = {"schema_version": 1, "host_id": "host-a", "zerofs_bin": str(ZEROFS), "ks_backend_guard": True,
                  "datasets": {"d1": {}},
                  "r2": {"endpoint": f"http://127.0.0.1:{self.port}", "bucket": "bucket", "prefix": "p",
                         "region": "auto", "allow_http": True}}
        self.cfg_s3 = self.tmp / "cfg-s3.json"
        self.cfg_s3.write_text(json.dumps(dict(common, registry_dir=str(self.tmp / "st-a"),
                                              runtime_dir=str(self.tmp / "rt-a"), mount_root=str(self.tmp / "mnt-a"))))
        self.cfg_zfs = self.tmp / "cfg-zfs.json"
        self.cfg_zfs.write_text(json.dumps(dict(common, backend="zfs", registry_dir=str(self.tmp / "st-z"),
                                               runtime_dir=str(self.tmp / "rt-z"), mount_root=str(self.tmp / "zmnt"),
                                               zfs={"pool": "ksp", "parent_dataset": "bots"})))
        self.env = dict(os.environ, PATH=f"{bindir}:{os.environ.get('PATH', '')}", KS_ZFS_FAKE_ROOT=str(self.fake_root), KS_MIGRATE_TOOLS=str(ROOT / "tools" / "ks_migrate"),
                        AWS_ACCESS_KEY_ID=AK, AWS_SECRET_ACCESS_KEY=SK, GRAIL_ALLOW_HTTP="1",
                        GRAIL_MASTER_KEY="cli-test-master-key", ZEROFS_PASSWORD="cli-test-password",
                        GRAIL_ZEROFS_BIN=str(ZEROFS))
        for k in ("SUDO_UID", "SUDO_GID"):
            self.env.pop(k, None)

    def _stop(self):
        self.ks("unmount", "--config", str(self.cfg_s3), "--dataset", "d1", "--json", check=False)
        self.s3.terminate()
        self.s3.wait(timeout=5)

    def ks(self, *args, check=True, config=None):
        env = dict(self.env)
        if config:
            env["GRAIL_CONFIG"] = str(config)
        p = subprocess.run([sys.executable, str(ROOT / "bin" / "keelstate"), *args], env=env,
                           capture_output=True, text=True, timeout=300)
        if check and p.returncode != 0:
            self.fail(f"keelstate {' '.join(args)} rc={p.returncode}\n{p.stdout[-2000:]}\n{p.stderr[-3000:]}")
        return p

    def test_cli_round_trip(self):
        from adapters import tree_digest
        c = str(self.cfg_s3)
        self.ks("promote", "--config", c, "--r2-config", "none", "--dataset", "d1", "--guard-mode", "rootless", "--json")
        m = self.tmp / "mnt-a" / "d1"
        (m / "marker.txt").write_text("v1")
        self.ks("history", "snapshot", "--config", c, "--r2-config", "none", "--dataset", "d1", "--source", str(m),
                "--tier", "hot", "--json")
        time.sleep(1.1)
        (m / "late.txt").write_text("late")
        (m / "scratch.tmp").write_text("tmp")
        self.ks("flush", "--config", c, "--r2-config", "none", "--dataset", "d1", "--json")
        live = self.tmp / "live"
        shutil.copytree(m, live, symlinks=True)
        self.ks("unmount", "--config", c, "--r2-config", "none", "--dataset", "d1", "--json")

        p = self.ks("zfs-migrate", "--dataset", "d1", "--to", "zfs", "--live-src", str(live), "--work-dir",
                    str(self.tmp / "w1"), "--execute", "--experimental", "--source-quiesced", "--json",
                    config=self.cfg_zfs)
        self.assertEqual(json.loads(p.stdout)["phase"], "CUTOVER", p.stdout)
        zds = self.tmp / "zmnt" / "d1"
        self.assertEqual(tree_digest(zds), tree_digest(live))
        (zds / "from-zfs.txt").write_text("zfs")
        subprocess.run([str(self.tmp / "bin" / "zfs"), "set", "readonly=on", "ksp/bots/d1"], env=self.env, check=True)
        zdig = tree_digest(zds)

        p = self.ks("zfs-migrate", "--dataset", "d1", "--to", "s3_zerofs", "--live-src", str(zds), "--work-dir",
                    str(self.tmp / "w2"), "--execute", "--experimental", "--source-quiesced", "--target-owner",
                    "host-a", "--json", config=self.cfg_zfs)
        out = json.loads(p.stdout)
        self.assertEqual(out["phase"], "CUTOVER", p.stdout)
        sidecars = list((self.tmp / "s3").rglob("migration-sidecar/*"))
        self.assertEqual(len(sidecars), 1, sidecars)

        self.ks("promote", "--config", c, "--r2-config", "none", "--dataset", "d1", "--guard-mode", "rootless", "--json")
        self.assertEqual(tree_digest(m), zdig)
        self.assertEqual((m / "scratch.tmp").read_text(), "tmp")
        self.ks("unmount", "--config", c, "--r2-config", "none", "--dataset", "d1", "--json")
        time.sleep(1)
        left = subprocess.run(["pgrep", "-f", "ksmz"], capture_output=True, text=True)
        mine = [ln for ln in left.stdout.splitlines() if "ksmz" in ln]
        self.assertEqual(mine, [], "migration zerofs processes left after CLI round trip")


if __name__ == "__main__":
    unittest.main()
