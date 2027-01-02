#!/usr/bin/env python3
"""Defensive security audit regression tests for the Keelstate OpenZFS backend."""
from __future__ import annotations

import base64
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
LIB = ROOT / "lib"
for _p in (str(LIB), str(ROOT / "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import zfs_gate_hermetic  # noqa: F401
from backends import ks_zfs_doctor, ks_zfs_tuner, zfs, zfs_gate, zfs_gate_helper, zfs_group, zfs_lease, zfs_profile, zfs_repl
from backends.base import BackendConfigError, BackendOpError


class TestFinding01GateHelperValidation(unittest.TestCase):
    def test_take_lock_rejects_traversal_and_shell_metachars(self):
        for bad_pool in ("../../tmp/evil", "pool;id", "pool$(whoami)", "-r", "pool/sub", ""):
            with self.assertRaises((ValueError, RuntimeError), msg=f"pool={bad_pool!r}"):
                zfs_gate_helper.take_lock(bad_pool)

    def test_read_witness_rejects_scope_traversal(self):
        with tempfile.TemporaryDirectory() as td:
            for bad_scope in ("../../etc/passwd", "a/b", "..", "-flag", ""):
                with self.assertRaises((ValueError, RuntimeError), msg=f"scope={bad_scope!r}"):
                    zfs_gate_helper.read_witness(td, bad_scope)

    def test_recv_mode_rejects_non_zfs_recv_argv(self):
        req = {
            "mode": "recv",
            "pool": "tank",
            "ds_path": "tank/bots/b1",
            "recv_argv": ["sh", "-c", "echo pwned"],
            "sudo": False,
        }
        payload = base64.b64encode(json.dumps(req).encode()).decode()
        with mock.patch.object(zfs_gate_helper, "take_lock"), \
             mock.patch.object(zfs_gate_helper, "zfs") as mock_zfs, \
             mock.patch.object(subprocess, "run") as mock_run, \
             mock.patch.object(sys, "argv", ["zfs_gate_helper.py", payload]):
            mock_zfs.return_value = subprocess.CompletedProcess(["zfs"], 1, b"", b"dataset does not exist")
            with self.assertRaises(SystemExit) as ctx:
                zfs_gate_helper.main()
            self.assertNotEqual(ctx.exception.code, 0)
            mock_run.assert_not_called()

    def test_cmds_mode_rejects_non_zfs_binary(self):
        req = {
            "mode": "cmds",
            "pool": "tank",
            "commands": [["sh", "-c", "id"]],
            "sudo": False,
        }
        payload = base64.b64encode(json.dumps(req).encode()).decode()
        with mock.patch.object(zfs_gate_helper, "take_lock"), \
             mock.patch.object(zfs_gate_helper, "zfs") as mock_zfs, \
             mock.patch.object(sys, "argv", ["zfs_gate_helper.py", payload]):
            with self.assertRaises((ValueError, SystemExit)):
                zfs_gate_helper.main()
            mock_zfs.assert_not_called()


class TestFinding02GateRemoteTempFile(unittest.TestCase):
    def test_remote_helper_does_not_use_fixed_tmp_path(self):
        class DummyRemoteRunner:
            ssh_target = "user@remote.example"
            use_sudo = True

        seen_calls = []

        def fake_run(argv, **kwargs):
            seen_calls.append((argv, kwargs))
            return subprocess.CompletedProcess(argv, 0, b"/tmp/ks-zfs-gate.abc123/helper.py\n", b"")

        with mock.patch.object(zfs_gate.subprocess, "run", side_effect=fake_run):
            argv, _fd = zfs_gate.helper_invocation(DummyRemoteRunner(), {"pool": "tank", "mode": "cmds", "commands": []})

        joined_all = " ".join(" ".join(c[0]) for c in seen_calls) + " " + " ".join(argv)
        self.assertNotIn("/tmp/ks-zfs-gate-helper.py", joined_all)
        self.assertIn("mktemp -d", joined_all)


class _MockRestoreRunner:
    """Minimal fake runner for testing ZfsPitrBackend._restore_impl filesystem behavior."""

    def __init__(self, snap_src_dir: Path, mnt_dir: Path):
        self.snap_src_dir = snap_src_dir
        self.mnt_dir = mnt_dir
        self.cmds = []

    def run(self, cmd, *, input_bytes=None, check=True, timeout=60.0):
        self.cmds.append(list(cmd))
        if cmd[:2] == ["zfs", "list"] and "-t" in cmd and "snapshot" in cmd:
            return zfs.ZfsCmdResult(0, "tank/bots/b1@ks-pitr-hot-e1-g1-20270102T000000Z\t1767312000\t0\t4096\t12345\t-\t1\th1\thot\t-\n", "")
        if cmd[:2] == ["zfs", "get"]:
            prop = cmd[-2]
            if "mountpoint" in prop:
                return zfs.ZfsCmdResult(0, f"{self.mnt_dir}\n", "")
            if "encryption" in prop:
                return zfs.ZfsCmdResult(0, "encryption\toff\n", "")
            return zfs.ZfsCmdResult(0, "off\n", "")
        if cmd[:2] == ["zfs", "clone"]:
            # Populate the tmp_mnt passed via -o mountpoint=...
            for arg in cmd:
                if arg.startswith("mountpoint="):
                    tmp_mnt = Path(arg.split("=", 1)[1])
                    # Copy fixture tree into tmp_mnt
                    for root, dirs, files in os.walk(self.snap_src_dir, followlinks=False):
                        rel = Path(root).relative_to(self.snap_src_dir)
                        (tmp_mnt / rel).mkdir(parents=True, exist_ok=True)
                        for d in dirs:
                            sp = Path(root) / d
                            if sp.is_symlink():
                                os.symlink(os.readlink(sp), tmp_mnt / rel / d)
                            else:
                                (tmp_mnt / rel / d).mkdir(parents=True, exist_ok=True)
                        for f in files:
                            sp = Path(root) / f
                            dp = tmp_mnt / rel / f
                            if sp.is_symlink():
                                os.symlink(os.readlink(sp), dp)
                            else:
                                dp.write_bytes(sp.read_bytes())
            return zfs.ZfsCmdResult(0, "", "")
        return zfs.ZfsCmdResult(0, "", "")


class TestFinding03RestoreSymlinksAndTraversal(unittest.TestCase):
    def _make_pitr(self, td: Path, snap_src: Path):
        mnt = td / "mnt"
        mnt.mkdir(exist_ok=True)
        reg = td / "reg"
        reg.mkdir(exist_ok=True)
        runner = _MockRestoreRunner(snap_src, mnt)
        ea = zfs.LocalZfsEpochAuthority(str(reg))
        ea.promote_epoch("b1", "h1", expect_epoch=0, promote_id="p1")
        st = zfs.ZfsStorageBackend(
            runner=runner,
            epoch_authority=ea,
            pool="tank",
            parent_dataset="bots",
            mount_root=str(td / "mounts"),
            zfs_cfg={"encryption": {"enabled": False}},
        )
        pitr = zfs.ZfsPitrBackend(runner=runner, storage=st, epoch_authority=ea, dataset="b1", host_id="h1")
        return pitr, mnt

    def test_restore_refuses_nested_dir_symlink_in_dest(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            (snap_src / "sub" / "nested").mkdir(parents=True)
            (snap_src / "sub" / "nested" / "payload.txt").write_text("from-snap")

            outside = td / "outside"
            outside.mkdir()
            dest = td / "dest"
            (dest / "sub").mkdir(parents=True)
            os.symlink(str(outside), dest / "sub" / "nested")

            pitr, _ = self._make_pitr(td, snap_src)
            with self.assertRaises(BackendOpError):
                pitr.restore("latest", to_dir=str(dest), promote=False)
            self.assertFalse((outside / "payload.txt").exists(), "wrote through nested dir symlink outside dest!")

    def test_restore_refuses_nested_file_symlink_in_dest(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            (snap_src / "sub").mkdir(parents=True)
            (snap_src / "sub" / "target.txt").write_text("overwritten")

            outside_file = td / "secret.txt"
            outside_file.write_text("original")
            dest = td / "dest"
            (dest / "sub").mkdir(parents=True)
            os.symlink(str(outside_file), dest / "sub" / "target.txt")

            pitr, _ = self._make_pitr(td, snap_src)
            with self.assertRaises(BackendOpError):
                pitr.restore("latest", to_dir=str(dest), promote=False)
            self.assertEqual(outside_file.read_text(), "original", "overwrote file outside dest via nested symlink!")

    def test_restore_preserves_ordinary_absolute_and_outward_symlinks_without_following(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            (snap_src / ".venv" / "bin").mkdir(parents=True)
            (snap_src / "node_modules" / ".bin").mkdir(parents=True)
            os.symlink("/usr/bin/python3", snap_src / ".venv" / "bin" / "python")
            os.symlink("../../../shared/tool.js", snap_src / "node_modules" / ".bin" / "tool")

            dest = td / "dest"
            pitr, _ = self._make_pitr(td, snap_src)
            res = pitr.restore("latest", to_dir=str(dest), promote=False)
            self.assertTrue(res["verified"])
            py_link = dest / ".venv" / "bin" / "python"
            nm_link = dest / "node_modules" / ".bin" / "tool"
            self.assertTrue(py_link.is_symlink())
            self.assertEqual(os.readlink(py_link), "/usr/bin/python3")
            self.assertTrue(nm_link.is_symlink())
            self.assertEqual(os.readlink(nm_link), "../../../shared/tool.js")

    def test_restore_refuses_symlink_dest_root(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            snap_src.mkdir()
            (snap_src / "a.txt").write_text("hi")
            outside = td / "outside"
            outside.mkdir()
            dest_link = td / "dest_link"
            os.symlink(str(outside), dest_link)

            pitr, _ = self._make_pitr(td, snap_src)
            with self.assertRaises(BackendOpError):
                pitr.restore("latest", to_dir=str(dest_link), promote=False)
            self.assertFalse((outside / "a.txt").exists())

    def test_restore_allows_safe_files_and_internal_symlink(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            (snap_src / "sub").mkdir(parents=True)
            (snap_src / "sub" / "a.txt").write_text("hello")
            os.symlink("a.txt", snap_src / "sub" / "link.txt")

            dest = td / "dest"
            pitr, _ = self._make_pitr(td, snap_src)
            res = pitr.restore("latest", to_dir=str(dest), promote=False)
            self.assertTrue(res["verified"])
            self.assertEqual((dest / "sub" / "a.txt").read_text(), "hello")
            self.assertTrue((dest / "sub" / "link.txt").is_symlink())

    def test_verify_only_handles_sqlite_filename_with_question_mark(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            snap_src = td / "snap_src"
            snap_src.mkdir()
            pitr, mnt = self._make_pitr(td, snap_src)
            snap_dir = mnt / ".zfs" / "snapshot" / "ks-pitr-hot-e1-g1-20270102T000000Z"
            snap_dir.mkdir(parents=True)
            db_path = snap_dir / "weird?mode=rw#frag.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("CREATE TABLE t (x INT)")
            conn.commit()
            conn.close()
            res = pitr.restore("latest", verify_only=True)
            self.assertEqual(res["sqlite_checked"], 1)


class TestFinding04TunerBoundariesAndRollback(unittest.TestCase):
    def test_apply_plan_rejects_disallowed_properties_and_modprobe_injection(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            sysfs = td / "sysfs"
            sysfs.mkdir()
            modprobe = td / "zfs.conf"
            plan = {
                "global_arc_params": {"zfs_arc_max": 1073741824},
                "modprobe_zfs_conf": "install zfs /bin/sh -c 'id > /tmp/pwn'\n",
                "verified_changes": {
                    "global_arc_params": {"zfs_arc_max": 1073741824},
                    "dataset_props": {
                        "rpool/ROOT/ubuntu": {"mountpoint": "/tmp/evil", "sync": "disabled"},
                    },
                },
            }
            with self.assertRaises(ValueError):
                ks_zfs_tuner.apply_plan(
                    plan,
                    execute=True,
                    write_modprobe=True,
                    sysfs_dir=sysfs,
                    modprobe_path=modprobe,
                    rollback_out=td / "rb.json",
                )

    def test_apply_plan_ignores_raw_modprobe_zfs_conf(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            sysfs = td / "sysfs"
            sysfs.mkdir()
            modprobe = td / "zfs.conf"
            plan = {
                "global_arc_params": {"zfs_arc_max": 1073741824},
                "modprobe_zfs_conf": "install zfs /bin/sh -c 'echo pwn'\n",
            }
            ks_zfs_tuner.apply_plan(
                plan,
                execute=True,
                write_modprobe=True,
                sysfs_dir=sysfs,
                modprobe_path=modprobe,
                rollback_out=td / "rb.json",
            )
            text = modprobe.read_text()
            self.assertNotIn("install zfs", text)
            self.assertIn("options zfs zfs_arc_max=1073741824", text)

    def test_apply_plan_enforces_allowed_prefixes(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            sysfs = td / "sysfs"
            sysfs.mkdir()
            plan = {
                "verified_changes": {
                    "global_arc_params": {},
                    "dataset_props": {
                        "tank/bots2/other": {"compression": "lz4"},
                    },
                },
            }
            with self.assertRaises(ValueError):
                ks_zfs_tuner.apply_plan(
                    plan,
                    execute=True,
                    sysfs_dir=sysfs,
                    rollback_out=td / "rb.json",
                    allowed_prefixes=["tank/bots"],
                )

    def test_rollback_rejects_arbitrary_modprobe_and_sysfs_paths(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            victim = td / "victim.txt"
            victim.write_text("do-not-touch")
            state = {
                "sysfs_dir": str(td),
                "prior_sysfs": {},
                "prior_modprobe": {
                    "modified": True,
                    "existed": False,
                    "path": str(victim),
                    "content": None,
                },
                "prior_datasets_props": {},
            }
            with self.assertRaises(ValueError):
                ks_zfs_tuner.rollback_from_state(state, execute=True)
            self.assertTrue(victim.exists(), "rollback deleted arbitrary file outside /etc/modprobe.d!")


class TestFinding05TunerScratchDestroy(unittest.TestCase):
    def test_measure_props_candidates_refuses_unowned_pool(self):
        old_copy = ks_zfs_tuner.SCRATCH_COPY_REAL
        ks_zfs_tuner.SCRATCH_COPY_REAL = True
        try:
            with mock.patch.object(ks_zfs_tuner, "_pool_imported", return_value=True), \
                 mock.patch.object(ks_zfs_tuner, "scratch_owned", return_value=False), \
                 mock.patch.object(ks_zfs_tuner, "run_cmd") as mock_cmd:
                with self.assertRaises(RuntimeError):
                    ks_zfs_tuner.measure_props_candidates(
                        scratch={"pool": "rpool", "token": "wrong", "img": "/nonexistent"},
                        bench_map={"rpool/prod": "rpool/d0"},
                        dataset_roles={},
                        baseline_ds_props={},
                        shared_dir=None,
                        deadline=1e18,
                        aa_result={"throughput_deltas_pct": [0.5]},
                    )
                for call in mock_cmd.call_args_list:
                    self.assertNotIn("destroy", call[0][0])
        finally:
            ks_zfs_tuner.SCRATCH_COPY_REAL = old_copy


class TestFinding06UnsafeTempFiles(unittest.TestCase):
    def test_atomic_write_text_immune_to_pid_symlink(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            outside = td / "outside.txt"
            outside.write_text("secret")
            target = td / "out.json"
            planted = td / f".{target.name}.tmp.{os.getpid()}"
            os.symlink(str(outside), planted)
            ks_zfs_tuner._atomic_write_text(target, "new-content")
            self.assertEqual(outside.read_text(), "secret")
            self.assertEqual(target.read_text(), "new-content")

    def test_open_lock_file_refuses_symlink(self):
        with tempfile.TemporaryDirectory() as td_s:
            td = Path(td_s)
            target = td / "real.txt"
            target.write_text("x")
            link = td / "lock"
            os.symlink(str(target), link)
            with self.assertRaises(OSError):
                ks_zfs_tuner.open_lock_file(link)


class TestFinding07SecretEnvLeakage(unittest.TestCase):
    def test_tuner_run_cmd_sanitizes_secret_env(self):
        with mock.patch.dict(os.environ, {"GRAIL_MASTER_KEY": "supersecret123", "AWS_SECRET_ACCESS_KEY": "awssecret"}):
            rc, out, _ = ks_zfs_tuner.run_cmd([sys.executable, "-c", "import os; print(os.environ.get('GRAIL_MASTER_KEY', ''), os.environ.get('AWS_SECRET_ACCESS_KEY', ''))"])
            self.assertEqual(rc, 0)
            self.assertNotIn("supersecret123", out)
            self.assertNotIn("awssecret", out)

    def test_command_fence_hook_sanitizes_secret_env(self):
        with mock.patch.dict(os.environ, {"GRAIL_MASTER_KEY": "supersecret123"}):
            hook = zfs_lease.CommandFenceHook([
                sys.executable, "-c",
                "import os, sys; sys.exit(0 if 'GRAIL_MASTER_KEY' not in os.environ else 1)"
            ])
            self.assertTrue(hook.fence("host-a", "scope1", 1))


class TestFinding08OperandValidation(unittest.TestCase):
    def test_profile_applier_rejects_invalid_dataset_name(self):
        class DummyRunner:
            def run(self, cmd, **kw):
                return zfs.ZfsCmdResult(0, "", "")

        applier = zfs_profile.ZfsProfileApplier(DummyRunner())
        prof = zfs_profile.TunedProfile(profile_id="p1", source="test", dataset_props={"compression": "lz4"})
        with self.assertRaises(BackendConfigError):
            applier.plan(["-r"], prof)

    def test_replicator_rejects_malicious_resume_token(self):
        class DummyRunner:
            def run(self, cmd, **kw):
                if "guid" in cmd:
                    return zfs.ZfsCmdResult(0, "999", "")
                if "receive_resume_token" in cmd:
                    return zfs.ZfsCmdResult(0, "-o evil=1", "")
                if cmd[:2] == ["zfs", "list"]:
                    return zfs.ZfsCmdResult(0, "", "")
                return zfs.ZfsCmdResult(0, "", "")

        rep = zfs_repl.ZfsReplicator(src_runner=DummyRunner(), dst_runner=DummyRunner())
        with self.assertRaises(BackendConfigError):
            rep.replicate_snapshot(src_ds="tank/a", dst_ds="tank/b", snap_short="s1", peer_id="p1")

    def test_command_fence_hook_rejects_option_injection_in_host(self):
        hook = zfs_lease.CommandFenceHook(["echo", "{host}", "{scope}", "{epoch}"])
        with self.assertRaises(BackendConfigError):
            hook.fence("-oProxyCommand=id", "scope1", 1)


if __name__ == "__main__":
    unittest.main()
