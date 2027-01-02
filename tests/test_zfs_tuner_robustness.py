"""Regression tests for ZFS auto-tuner robustness: small-RAM, low-disk, vdev kstat, deadline, CLI flags."""
from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lib" / "backends"))

import ks_zfs_tuner as t  # noqa: E402


def _make_probe(ram_mib: int, cur_c_max_mib: int | None = None, non_arc_mib: int = 0) -> dict:
    ram = ram_mib * t.MIB
    c_max = (cur_c_max_mib * t.MIB) if cur_c_max_mib is not None else (ram // 4)
    return {
        "hostname": "test-host",
        "memory": {"total_bytes": ram, "non_arc_used_bytes": non_arc_mib * t.MIB},
        "zfs_version": t.parse_zfs_version("zfs-2.4.5-1"),
        "is_proxmox": False,
        "has_l2arc": False,
        "has_slog": False,
        "arcstats_snapshot": {"c_max": c_max, "c_min": min(32 * t.MIB, ram // 8)},
        "modprobe_zfs_conf": {"exists": False, "params": {}},
    }


class TestSmallMemorySafety(unittest.TestCase):
    def test_build_plan_never_exceeds_ram_on_small_hosts(self) -> None:
        for ram_mib in (256, 512, 1024, 2048, 4096):
            for role in ("dedicated", "mixed", "proxmox"):
                plan = t.build_plan(_make_probe(ram_mib, non_arc_mib=int(ram_mib * 0.4)), host_role=role)
                gp = plan["global_arc_params"]
                ram = ram_mib * t.MIB
                self.assertLessEqual(gp["zfs_arc_max"], int(ram * 0.75), f"ram={ram_mib} role={role}")
                self.assertLessEqual(gp["zfs_arc_min"], gp["zfs_arc_max"] // 2, f"ram={ram_mib} role={role}")
                self.assertLessEqual(gp["zfs_arc_min"], ram // 4, f"ram={ram_mib} role={role}")
                self.assertLessEqual(gp["zfs_arc_sys_free"], ram // 8, f"ram={ram_mib} role={role}")
                self.assertGreater(gp["zfs_arc_max"], 0)
                self.assertGreater(gp["zfs_arc_min"], 0)

    def test_generate_candidate_policies_never_oversubscribes_small_ram(self) -> None:
        roles = {"p/hot": {"role": "hot", "total_bytes": 400 * t.MIB, "compressed_bytes": 400 * t.MIB}}
        for ram_mib in (256, 512, 1024):
            probe = _make_probe(ram_mib, cur_c_max_mib=ram_mib // 4)
            cands = t.generate_candidate_policies(probe, roles, host_role="mixed")
            for c in cands:
                gp = c.get("global_arc_params") or {}
                if "zfs_arc_max" in gp:
                    self.assertLessEqual(gp["zfs_arc_max"], int(ram_mib * t.MIB * 0.75))
                if "zfs_arc_min" in gp and "zfs_arc_max" in gp:
                    self.assertLessEqual(gp["zfs_arc_min"], gp["zfs_arc_max"] // 2)
                    self.assertLessEqual(gp["zfs_arc_min"], (ram_mib * t.MIB) // 4)

    def test_generate_candidate_policies_skips_raise_when_ram_oversubscribed(self) -> None:
        probe = _make_probe(2048, cur_c_max_mib=128)
        roles = {"p/hot": {"role": "hot", "total_bytes": 400 * t.MIB, "compressed_bytes": 400 * t.MIB}}
        cands = t.generate_candidate_policies(probe, roles, host_role="mixed", other_workloads_gb=1.8)
        names = [c["name"] for c in cands]
        self.assertNotIn("raise_arc_ceiling", names)

    def test_generate_candidate_policies_respects_tight_guest_reservation(self) -> None:
        # 2 GiB RAM with 1.5 GiB reserved for guests leaves ~102 MiB after 20% OS reserve:
        # must NOT recommend raising ARC from 128 MiB to 256 MiB.
        probe = _make_probe(2048, cur_c_max_mib=128)
        roles = {"p/hot": {"role": "hot", "total_bytes": 400 * t.MIB, "compressed_bytes": 400 * t.MIB}}
        cands = t.generate_candidate_policies(probe, roles, host_role="mixed", promised_guest_bytes=int(1.5 * t.GIB))
        names = [c["name"] for c in cands]
        self.assertNotIn("raise_arc_ceiling", names)


class TestLowDiskPreflight(unittest.TestCase):
    def test_check_scratch_storage_rejects_insufficient_free_space(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_stvfs = mock.Mock(f_bavail=50 * 1024, f_frsize=4096)  # ~200 MiB free
            with mock.patch.object(t, "_mount_info", return_value=("/tmp", "tmpfs", "tmpfs")), \
                 mock.patch.object(os, "statvfs", return_value=fake_stvfs):
                with self.assertRaisesRegex(RuntimeError, "Insufficient free space"):
                    t.check_scratch_storage(Path(td), min_free_bytes=2 * t.GIB + 256 * t.MIB)

    def test_check_scratch_storage_accepts_sufficient_free_space(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_stvfs = mock.Mock(f_bavail=1024 * 1024, f_frsize=4096)  # 4 GiB free
            with mock.patch.object(t, "_mount_info", return_value=("/tmp", "ext4", "/dev/sda1")), \
                 mock.patch.object(os, "statvfs", return_value=fake_stvfs):
                resolved = t.check_scratch_storage(Path(td), min_free_bytes=2 * t.GIB + 256 * t.MIB)
                self.assertEqual(resolved, Path(td).resolve())


    def test_sparse_scratch_accepts_normal_setup_with_less_than_virtual_capacity(self) -> None:
        class PreflightPassed(Exception):
            pass

        roles = {"p/data": {"role": "hot", "total_bytes": 100 * t.MIB, "file_count": 200}}

        def attempt(free_mib):
            fake = mock.Mock(f_bavail=free_mib * 256, f_frsize=4096)
            with tempfile.TemporaryDirectory() as td:
                original = t.check_scratch_storage

                def check(*args, **kwargs):
                    original(*args, **kwargs)
                    raise PreflightPassed()

                with mock.patch.object(t, "_pool_imported", return_value=False), \
                     mock.patch.object(t, "_mount_info", return_value=(td, "ext4", "/dev/sda1")), \
                     mock.patch.object(t, "check_scratch_storage", side_effect=check), \
                     mock.patch.object(os, "statvfs", return_value=fake):
                    t.create_scratch_replay(roles, "ks_preflight_test_pool", Path(td), Path(td) / "journal", {})

        # The sparse image is 2 GiB, but a 100 MiB replay fits comfortably in 1 GiB.
        with self.assertRaises(PreflightPassed):
            attempt(1024)
        with self.assertRaisesRegex(RuntimeError, "Insufficient free space"):
            attempt(200)

    def test_scratch_estimate_accounts_for_property_rewrites(self) -> None:
        roles = {"p/data": {"total_bytes": 512 * t.MIB, "file_count": 100}}
        with mock.patch.object(t, "SCRATCH_COPY_REAL", False):
            normal = t.estimate_scratch_free_bytes(roles, 2 * t.GIB)
            self.assertEqual(t.estimate_scratch_free_bytes(roles, 2 * t.GIB, tune_props=True), normal)
        with mock.patch.object(t, "SCRATCH_COPY_REAL", True):
            tuning = t.estimate_scratch_free_bytes(roles, 2 * t.GIB, tune_props=True)
        self.assertGreaterEqual(normal, 512 * t.MIB)
        self.assertLess(normal, 2 * t.GIB)
        self.assertGreater(tuning, normal + 512 * t.MIB)
        self.assertLessEqual(t.estimate_scratch_free_bytes({"p": {"total_bytes": 10 * t.GIB}}, 2 * t.GIB), 2 * t.GIB + 128 * t.MIB)

    def test_property_arm_trims_only_when_backing_space_is_low(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            scratch = {"pool": "ks_scratch", "img": str(Path(td) / "scratch.img")}
            info = {"total_bytes": 64 * t.MIB}
            free = [1024 * t.MIB]

            def fake_statvfs(_):
                return mock.Mock(f_bavail=free[0] // 4096, f_frsize=4096)

            def trim(cmd, **kwargs):
                self.assertEqual(cmd, ["zpool", "trim", "-w", "ks_scratch"])
                free[0] = 1024 * t.MIB
                return 0, "", ""

            with mock.patch.object(os, "statvfs", side_effect=fake_statvfs), \
                 mock.patch.object(t, "_require_scratch") as owned, \
                 mock.patch.object(t, "run_cmd", side_effect=trim) as run:
                self.assertTrue(t._ensure_props_arm_space(scratch, info))
                run.assert_not_called()
                free[0] = 100 * t.MIB
                self.assertTrue(t._ensure_props_arm_space(scratch, info))
                owned.assert_called_once_with(scratch)
                self.assertEqual(run.call_count, 1)
                free[0] = 100 * t.MIB
                run.side_effect = None
                self.assertFalse(t._ensure_props_arm_space(scratch, info))


    def test_scratch_estimate_uses_only_files_replayed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Sparse file metadata is enough: estimation must not read file contents.
            for i in range(3):
                with open(root / ("db%d.sqlite" % i), "wb") as f:
                    f.truncate(100 * t.MIB)
            (root / "real.bin").write_bytes(b"x" * (300 * 1024))
            roles = {"p/data": {"mountpoint": str(root), "total_bytes": 300 * t.MIB}}
            with mock.patch.object(t, "SCRATCH_COPY_REAL", False):
                synthetic = t.estimate_scratch_free_bytes(roles, 2 * t.GIB)
            with mock.patch.object(t, "SCRATCH_COPY_REAL", True):
                real = t.estimate_scratch_free_bytes(roles, 2 * t.GIB)
            self.assertGreaterEqual(synthetic, 128 * t.MIB + 200 * t.MIB)
            self.assertLess(real - synthetic, 140 * t.MIB)
            self.assertGreater(real - synthetic, 100 * t.MIB)


class TestMonotonicVdevBytesRead(unittest.TestCase):
    def test_reads_cumulative_arc_and_direct_bytes_from_iostats(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "ks_pool"
            p.mkdir()
            (p / "iostats").write_text(
                "136600 1 0x01 26 7072 1 2\n"
                "name type data\n"
                "arc_read_count 4 100\n"
                "arc_read_bytes 4 4518266368\n"
                "direct_read_bytes 4 1048576\n",
                encoding="utf-8",
            )
            self.assertEqual(t.read_vdev_bytes_read("ks_pool", kstat_root=Path(td)), 4518266368 + 1048576)

    def test_returns_none_when_kstat_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            self.assertIsNone(t.read_vdev_bytes_read("no_such_pool", kstat_root=Path(td)))


class TestCliTunePropsOptIn(unittest.TestCase):
    def test_tune_props_is_off_by_default_and_enabled_by_flag(self) -> None:
        captured: list[bool] = []

        def fake_pipeline(**kwargs):
            captured.append(kwargs["tune_props"])
            return {
                "elapsed_sec": 0.1,
                "dataset_roles": {},
                "verification": {"verdict": "NO_CHANGE"},
                "verified_changes": {},
                "property_recommendations_new_writes_only": {},
            }

        with tempfile.TemporaryDirectory() as td, mock.patch.object(t, "run_auto_verify_pipeline", side_effect=fake_pipeline):
            rc1 = t.main(["auto", "--datasets", "tank/a", "--out-dir", td])
            rc2 = t.main(["auto", "--datasets", "tank/a", "--tune-props", "--out-dir", td])
            rc3 = t.main(["auto", "--datasets", "tank/a", "--tune-props", "--no-tune-props", "--out-dir", td])
            self.assertEqual((rc1, rc2, rc3), (0, 0, 0))
            self.assertEqual(captured, [False, True, False])


class TestDeadlineAndPairValidation(unittest.TestCase):
    def test_verify_pairs_must_be_positive(self) -> None:
        with self.assertRaisesRegex(ValueError, "verify_pairs must be >= 1"):
            t.run_auto_verify_pipeline(["tank/a"], verify_pairs=0)


if __name__ == "__main__":
    unittest.main()
