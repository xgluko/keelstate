"""Mixed S3/ZFS fleet: per-dataset backend resolution and daemon status mapping."""
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
_loader = SourceFileLoader("grailctl_mixed", str(ROOT / "bin/grailctl"))
ctl = module_from_spec(spec_from_loader(_loader.name, _loader))
_loader.exec_module(ctl)

_ws_spec = importlib.util.spec_from_file_location("ws_mixed", ROOT / "fleet" / "keelstate-watch-sync.py")
ws = importlib.util.module_from_spec(_ws_spec)
sys.path.insert(0, str(ROOT / "fleet"))
_ws_spec.loader.exec_module(ws)


class MixedFleetConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        (root / "reg" / "workspaces").mkdir(parents=True)
        self.config = root / "config.json"
        self.base = {
            "host_id": "host-a", "registry_dir": str(root / "reg"), "runtime_dir": str(root / "rt"),
            "mount_root": str(root / "mnt"),
            "zfs": {"pool": "tank", "parent_dataset": "bots", "use_sudo": True},
            "datasets": [
                {"id": "s3-a"},
                {"id": "zfs-b", "backend": "zfs", "zfs": {"parent_dataset": "fleet2"}},
            ],
        }
        env = mock.patch.dict(os.environ, {"GRAIL_R2_CONFIG": "none", "HOME": str(root)})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("GRAIL_BACKEND", None)

    def resolve(self, ds, extra=(), raw=None):
        self.config.write_text(json.dumps(raw or self.base))
        args = ctl.build_parser().parse_args(["status", "--config", str(self.config), "--r2-config", "none",
                                              "--dataset", ds, *extra])
        cfg, _ = ctl._resolve_config(args)
        return cfg

    def test_dataset_backend_selects_zfs_and_merges_zfs_section(self):
        cfg = self.resolve("zfs-b")
        self.assertEqual(cfg["backend"], "zfs")
        self.assertEqual(cfg["zfs"], {"pool": "tank", "parent_dataset": "fleet2", "use_sudo": True})

    def test_dataset_without_backend_keeps_default(self):
        cfg = self.resolve("s3-a")
        self.assertEqual(cfg["backend"], "s3_zerofs")
        self.assertEqual(cfg["zfs"]["parent_dataset"], "bots")

    def test_s3_only_fleet_unchanged(self):
        raw = {k: v for k, v in self.base.items() if k != "zfs"}
        raw["datasets"] = [{"id": "s3-a"}]
        self.assertEqual(self.resolve("s3-a", raw=raw)["backend"], "s3_zerofs")
        raw["backend"] = "zfs"
        self.assertEqual(self.resolve("s3-a", raw=raw)["backend"], "zfs")

    def test_cli_flag_wins(self):
        self.assertEqual(self.resolve("zfs-b", extra=["--backend", "s3_zerofs"])["backend"], "s3_zerofs")

    def test_dataset_backend_beats_env(self):
        with mock.patch.dict(os.environ, {"GRAIL_BACKEND": "s3_zerofs"}):
            self.assertEqual(self.resolve("zfs-b")["backend"], "zfs")
            self.assertEqual(self.resolve("s3-a")["backend"], "s3_zerofs")


class DaemonZfsStatusMappingTests(unittest.TestCase):
    def test_s3_status_passthrough(self):
        st = {"ok": True, "r2_ok": True, "r2_owner": "h", "r2_epoch": 3}
        self.assertIs(ws.zfs_status_as_authority(st), st)

    def test_zfs_status_maps_owner_and_epoch(self):
        st = {"ok": True, "backend": "zfs", "mounted": True,
              "owner_record": {"owner": "host-a", "epoch": 4},
              "zfs_properties": {"org.keelstate:epoch": "4"}}
        out = ws.zfs_status_as_authority(st)
        self.assertEqual((out["r2_ok"], out["r2_owner"], out["r2_epoch"], out["local_epoch"], out["fenced"]),
                         (True, "host-a", 4, 4, False))

    def test_zfs_stale_mounted_epoch_is_fenced(self):
        st = {"ok": True, "backend": "zfs", "mounted": True,
              "owner_record": {"owner": "host-b", "epoch": 5},
              "zfs_properties": {"org.keelstate:epoch": "4"}}
        self.assertTrue(ws.zfs_status_as_authority(st)["fenced"])

    def test_zfs_unpromoted(self):
        out = ws.zfs_status_as_authority({"ok": True, "backend": "zfs", "exists": False, "owner_record": None})
        self.assertEqual((out["r2_ok"], out["r2_owner"], out["r2_epoch"], out["mounted"]), (True, None, None, False))

    def test_guard_accepts_own_zfs_dataset(self):
        st = {"ok": True, "backend": "zfs", "mounted": True,
              "owner_record": {"owner": "host-a", "epoch": 2}, "zfs_properties": {"org.keelstate:epoch": "2"}}
        with mock.patch.object(ws, "run_json_cmd", return_value=(0, st)):
            safe, reason, _ = ws.check_standby_epoch_guard("g", "c", "zfs-b", "host-a", {"known_epoch": 2}, {})
        self.assertTrue(safe, reason)

    def test_guard_rejects_foreign_zfs_owner(self):
        st = {"ok": True, "backend": "zfs", "mounted": False,
              "owner_record": {"owner": "host-b", "epoch": 3}, "zfs_properties": {}}
        with mock.patch.object(ws, "run_json_cmd", return_value=(0, st)):
            safe, reason, _ = ws.check_standby_epoch_guard("g", "c", "zfs-b", "host-a", {"known_epoch": 2}, {})
        self.assertFalse(safe)
        self.assertIn("standby_took_over", reason)



_mig_spec = importlib.util.spec_from_file_location("mig_mixed", ROOT / "fleet" / "keelstate-migrate.py")
mig = importlib.util.module_from_spec(_mig_spec)
_mig_spec.loader.exec_module(mig)


class ZfsOnlyDaemonCredsAndBackendsTests(unittest.TestCase):
    def test_resolve_fleet_backends_mixed_and_all_zfs(self):
        cfg = {
            "datasets": [
                {"id": "s3-a"},
                {"id": "zfs-b", "backend": "zfs"},
            ]
        }
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GRAIL_BACKEND", None)
            b = ws.resolve_fleet_backends(cfg, [{"dataset_id": "s3-a"}, {"dataset_id": "zfs-b"}])
        self.assertEqual(b, {"s3-a": "s3_zerofs", "zfs-b": "zfs"})

        cfg_zfs = {"datasets": [{"id": "zfs-b", "backend": "zfs"}]}
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GRAIL_BACKEND", None)
            b2 = ws.resolve_fleet_backends(cfg_zfs, [{"dataset_id": "zfs-b"}])
        self.assertEqual(b2, {"zfs-b": "zfs"})

    def test_load_bundle_once_all_zfs_without_s3_creds(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            env = ws.load_bundle_once("", "", require_s3_creds=False)
            self.assertIsInstance(env, dict)
            with self.assertRaises(RuntimeError):
                ws.load_bundle_once("", "", require_s3_creds=True)


class ZfsShadowGuardTests(unittest.TestCase):
    def test_accepts_direct_zfs_mount_and_rejects_ancestor_zfs_mount(self):
        fake_mounts = [
            ("10", "/", "zfs"),
            ("20", "/mnt/zfs-b", "zfs"),
            ("30", "/mnt/s3-a", "fuse.zerofs"),
        ]
        with mock.patch.object(mig, "parse_mountinfo", return_value=fake_mounts):
            ok_direct, msg_direct = mig.check_mountpoint_shadow_guard(Path("/mnt/zfs-b"), False)
            self.assertTrue(ok_direct, msg_direct)
            self.assertIn("verified_zfs_mount", msg_direct)

            ok_anc, msg_anc = mig.check_mountpoint_shadow_guard(Path("/mnt/unmounted-ds"), False)
            self.assertFalse(ok_anc)
            self.assertIn("shadow_guard_blocked", msg_anc)

            ok_fuse, msg_fuse = mig.check_mountpoint_shadow_guard(Path("/mnt/s3-a"), False)
            self.assertTrue(ok_fuse, msg_fuse)
            self.assertIn("verified_fuse_mount", msg_fuse)


class ZfsIsoSelectorTests(unittest.TestCase):
    def _make_pitr(self, snaps):
        from backends.zfs import ZfsPitrBackend
        pitr = ZfsPitrBackend.__new__(ZfsPitrBackend)
        pitr.dataset = "zfs-b"
        pitr._list_raw_snapshots = lambda: list(snaps)
        return pitr

    def test_iso_and_relative_and_head_selectors(self):
        from backends.base import BackendConfigError
        # Sorted newest-first as _list_raw_snapshots returns
        snaps = [
            {"name": "p/zfs-b@s3", "short_name": "s3", "guid": "300", "created_epoch": 1798910300, "created_at": "2027-01-02T17:18:20Z"},
            {"name": "p/zfs-b@s2", "short_name": "s2", "guid": "200", "created_epoch": 1798910200, "created_at": "2027-01-02T17:16:40Z"},
            {"name": "p/zfs-b@s1", "short_name": "s1", "guid": "100", "created_epoch": 1798910100, "created_at": "2027-01-02T17:15:00Z"},
        ]
        pitr = self._make_pitr(snaps)
        self.assertEqual(pitr._resolve_selector("head")["short_name"], "s3")
        self.assertEqual(pitr._resolve_selector("latest")["short_name"], "s3")
        # Exact timestamp
        self.assertEqual(pitr._resolve_selector("2027-01-02T17:16:40Z")["short_name"], "s2")
        # PITR floor between s1 (17:15:00Z) and s2 (17:16:40Z) -> s1
        self.assertEqual(pitr._resolve_selector("2027-01-02T17:16:00Z")["short_name"], "s1")
        # Offset timezone (+03:00): 20:17:00+03:00 == 17:17:00Z -> s2
        self.assertEqual(pitr._resolve_selector("2027-01-02T20:17:00+03:00")["short_name"], "s2")
        # Before earliest snapshot -> error
        with self.assertRaises(BackendConfigError):
            pitr._resolve_selector("2027-01-02T17:14:59Z")
        # Relative selector (-1s from 17:16:50Z -> 17:16:49Z -> s2)
        import datetime as _dt
        fixed_now = _dt.datetime(2027, 1, 2, 17, 16, 50, tzinfo=_dt.timezone.utc)
        with mock.patch("backends.zfs.datetime") as mdt:
            mdt.datetime.now.return_value = fixed_now
            mdt.timedelta = _dt.timedelta
            mdt.timezone = _dt.timezone
            self.assertEqual(pitr._resolve_selector("-10s")["short_name"], "s2")


class ZfsPitrCheckAndUsageUnitTests(unittest.TestCase):
    def test_zfs_pitr_check_healthy_and_epoch_ahead(self):
        class FakeStorage:
            pool = "tank"
            def dataset_path(self, ds): return f"tank/bots/{ds}"
            def dataset_exists(self, p): return True
            def get_prop(self, p, k): return "2"

        class FakeAuth:
            def __init__(self, ep): self.ep = ep
            def get_owner(self, ds): return {"owner": "h1", "epoch": self.ep}, "etag"

        class FakePitr:
            def __init__(self, snaps): self._snaps = snaps
            def list_history(self, limit=50): return {"snapshots": self._snaps}

        cfg = {"host_id": "h1", "backend": "zfs", "zfs": {"pool": "tank"}}
        with mock.patch("backends.build_zfs_backends", return_value=(FakeStorage(), FakeAuth(2), FakePitr([{"short_name": "s1", "epoch": 2}]))):
            h = ctl._zfs_pitr_check_dataset(cfg, "zfs-b")
        self.assertTrue(h["ok"])
        self.assertFalse(h["alert"])
        self.assertEqual(h["exit_code"], 0)

        # Snapshot epoch ahead of owner epoch -> alert rc=1
        with mock.patch("backends.build_zfs_backends", return_value=(FakeStorage(), FakeAuth(1), FakePitr([{"short_name": "s2", "epoch": 3}]))):
            h2 = ctl._zfs_pitr_check_dataset(cfg, "zfs-b")
        self.assertFalse(h2["ok"])
        self.assertTrue(h2["alert"])
        self.assertEqual(h2["reason"], "ring_epoch_ahead")
        self.assertEqual(h2["exit_code"], 1)


class MountpointClaimTests(unittest.TestCase):
    """_claim_root_owned_mountpoint must never follow symlinks or take over non-root-owned dirs."""

    def _storage(self, mnt):
        from backends.zfs import ZfsStorageBackend
        st = ZfsStorageBackend.__new__(ZfsStorageBackend)
        st.get_prop = lambda ds, k: mnt
        return st

    def test_claim_goes_through_privileged_helper_and_fails_if_unwritable(self):
        import tempfile, os
        from unittest import mock
        from backends.base import BackendOpError
        with tempfile.TemporaryDirectory() as d:
            calls = []
            def fake(argv, **k):
                calls.append(argv)
                return mock.Mock(stdout='{"ok": false, "reason": "open_refused"}\n', returncode=1)
            with mock.patch("backends.zfs.subprocess.run", side_effect=fake),                     mock.patch("backends.zfs.os.access", return_value=False),                     mock.patch("backends.zfs.os.geteuid", return_value=1000):
                with self.assertRaises(BackendOpError):
                    self._storage(d)._claim_root_owned_mountpoint("x", "p/x", d)
            self.assertEqual(len(calls), 1)
            self.assertIn("zfs_claim_helper.py", " ".join(calls[0]))
            self.assertEqual(calls[0][:2], ["sudo", "-n"])


class ClaimHelperTests(unittest.TestCase):
    def run_helper(self, *args):
        import subprocess, sys, json
        r = subprocess.run([sys.executable, str(ROOT / "lib" / "backends" / "zfs_claim_helper.py"), *args],
                           capture_output=True, text=True, timeout=30)
        return json.loads(r.stdout.strip().splitlines()[-1])

    def test_symlink_refused_or_not_root(self):
        import tempfile, os
        with tempfile.TemporaryDirectory() as d:
            real = os.path.join(d, "real"); os.mkdir(real)
            link = os.path.join(d, "lnk"); os.symlink(real, link)
            res = self.run_helper(link, "p/x", "x", str(os.getuid()), str(os.getgid()))
            self.assertFalse(res["ok"])
            self.assertIn(res["reason"], ("not_root", "open_refused"))
            self.assertTrue(os.path.islink(link))


class ReconcileMountsSourceTests(unittest.TestCase):
    def test_zfs_mounts_only_for_zfs_datasets(self):
        src = (ROOT / "fleet" / "keelstate-watch-sync.py").read_text()
        self.assertIn('ds_id in live_zfs_mounts and ds_backends.get(ds_id) == "zfs"', src)

if __name__ == "__main__":
    unittest.main()
