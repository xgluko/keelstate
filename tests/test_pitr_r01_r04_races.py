#!/usr/bin/env python3
"""Deterministic PITR handover races against loopback S3 and stock ZeroFS."""
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import pitr_lib
from mount_guard import MountGuard
import s3_epoch
import bot_ws_lib as ws

RCLONE = shutil.which("rclone") or "/home/box/bin/rclone"
ZEROFS = ROOT / "bin" / "zerofs"
ACCESS_KEY = "local-test-access"
SECRET_KEY = "local-test-secret"
MASTER_KEY = "local-test-master-key"


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _load_grailctl():
    loader = SourceFileLoader("grailctl_r01_r04", str(ROOT / "bin" / "grailctl"))
    module = module_from_spec(spec_from_loader(loader.name, loader))
    loader.exec_module(module)
    return module


class EpochOwner:
    def __init__(self):
        self.epoch = 1
        self.owner = "writer-a"

    def get_owner(self, dataset):
        return {"dataset": dataset, "epoch": self.epoch, "owner": self.owner}, '"owner-etag"'


class PitrHandoverRaces(unittest.TestCase):
    def setUp(self):
        if not Path(RCLONE).is_file() or not os.access(RCLONE, os.X_OK):
            self.fail(f"rclone serve s3 is required: {RCLONE}")
        if not ZEROFS.is_file():
            self.fail(f"Run this suite with the stock ZeroFS binary linked at {ZEROFS}")

        self.tmp = tempfile.TemporaryDirectory(prefix="pitr-races-", dir="/dev/shm")
        self.addCleanup(self.tmp.cleanup)
        self.s3_root = Path(self.tmp.name, "s3")
        (self.s3_root / "bucket").mkdir(parents=True)
        self.mount_guard = MountGuard(self.tmp.name)
        self.addCleanup(self.mount_guard.close)
        self.port = _free_port()
        self.proc = subprocess.Popen(
            [RCLONE, "serve", "s3", str(self.s3_root), "--addr", f"127.0.0.1:{self.port}",
             "--auth-key", f"{ACCESS_KEY},{SECRET_KEY}", "--quiet"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self.addCleanup(self._stop_s3)
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self.client = s3_epoch.S3Client(
            self.endpoint, "bucket", ACCESS_KEY, SECRET_KEY, region="us-east-1", timeout=2.0
        )
        self.addCleanup(self.client.close)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.fail(f"rclone exited during startup with {self.proc.returncode}")
            try:
                status, _, _ = self.client.request("GET", "m9/pitr/races/ring.json")
                if status == 404:
                    break
            except (OSError, s3_epoch.S3EpochError):
                time.sleep(0.05)
        else:
            self.fail("rclone serve s3 did not become ready")

        self.owner = EpochOwner()
        self.s3 = pitr_lib.MeteredS3(self.client)
        self.writer_a = pitr_lib.PitrStore(self.s3, "m9", "races", MASTER_KEY, "writer-a", self.owner)
        self.writer_b = pitr_lib.PitrStore(self.s3, "m9", "races", MASTER_KEY, "writer-b", self.owner)
        self.writer_c = pitr_lib.PitrStore(self.s3, "m9", "races", MASTER_KEY, "writer-c", self.owner)
        self.source = Path(self.tmp.name, "source")
        self.source.mkdir()

    def _stop_s3(self):
        proc = getattr(self, "proc", None)
        if proc is None:
            return
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        self.assertIsNotNone(proc.poll(), "rclone server was left running")
        self.mount_guard.assert_unchanged(self)

    def put_source(self, text):
        (self.source / "value.txt").write_text(text, encoding="utf-8")

    def snapshot(self, store, text, epoch):
        self.put_source(text)
        return store.snapshot(str(self.source), expected_epoch=epoch, full=True)

    def ring(self, store):
        value, _, warnings = store.read_ring(verify=True)
        self.assertFalse(warnings)
        return value

    def restore_text(self, store):
        target = Path(self.tmp.name, f"restore-{time.monotonic_ns()}")
        store.restore("latest", to_dir=str(target))
        return (target / "value.txt").read_text(encoding="utf-8")

    def test_r01_abandoned_freeze_cannot_drop_snapshot_from_delayed_handover(self):
        self.snapshot(self.writer_a, "txg-one", 1)
        handover = self.writer_b.prepare_ring_handover()

        ring, etag, _ = self.writer_b.read_ring(verify=True)
        ring["handover_started_at"] = time.time() - 31
        ring["sha256"] = pitr_lib.compute_canonical_sha256(ring)
        status, _, _ = self.client.request(
            "PUT", self.writer_b.ring_key(),
            pitr_lib.canonical_json_bytes(ring, omit_sha256=False),
            extra_headers={"If-Match": etag, "Content-Type": "application/json"},
        )
        self.assertIn(status, (200, 201, 204))

        recovered = self.writer_a.recover_abandoned_handover(abandon_secs=30)
        self.assertTrue(recovered["recovered"])
        self.snapshot(self.writer_a, "txg-two", 1)
        self.owner.epoch, self.owner.owner = 2, "writer-b"

        # A promoter resuming with the old handover token must observe current
        # ring state; it cannot replace the entry committed after abandonment.
        self.writer_b.fence_ring_after_handover(2, handover["handover_id"])
        self.assertEqual([e["txg"] for e in self.ring(self.writer_b)["entries"]], [1, 2])
        self.assertEqual(self.restore_text(self.writer_b), "txg-two")

    def test_r02_snapshot_committed_at_freeze_cas_survives_retries_and_pitr_off_takeover(self):
        owner_store = s3_epoch.EpochStore(self.client, "m9")
        owner_store.promote_epoch("races", "writer-a", initial_owner=(None, None))
        self.snapshot(self.writer_a, "txg-one", 1)
        original_request = self.client.request
        injected = {"done": False}

        def commit_before_freeze(method, key="", body=b"", query=None, extra_headers=None):
            headers = {name.lower(): value for name, value in (extra_headers or {}).items()}
            if (not injected["done"] and method == "PUT" and key == self.writer_b.ring_key()
                    and "if-match" in headers):
                injected["done"] = True
                self.client.request = original_request
                self.snapshot(self.writer_a, "txg-two", 1)
                self.client.request = commit_before_freeze
            return original_request(method, key, body, query, extra_headers)

        self.client.request = commit_before_freeze
        try:
            freeze = self.writer_b.prepare_ring_handover()
        finally:
            self.client.request = original_request
        self.assertTrue(injected["done"], "fault injection did not reach the ring CAS")
        self.assertEqual([e["txg"] for e in self.ring(self.writer_b)["entries"]], [1, 2])

        self.owner.epoch, self.owner.owner = 2, "writer-b"
        self.writer_b.fence_ring_after_handover(2, freeze["handover_id"])
        owner_store.promote_epoch("races", "writer-b", expect_epoch=1, extra_fields={"pitr_ring": True})
        # A PITR-off successor still has to advance the existing ring fence.
        self.owner.epoch, self.owner.owner = 3, "writer-c"
        registry = Path(self.tmp.name, "registry-pitr-off")
        cfg = {
            "registry_dir": str(registry),
            "runtime_dir": str(registry / "runtime"),
            "mount_root": str(registry / "mount"),
            "bucket": "bucket",
            "prefix": "m9",
            "s3_url": "s3://bucket/m9",
            "s3_endpoint": self.endpoint,
            "host_id": "writer-c",
            "access_key": ACCESS_KEY,
            "secret_key": SECRET_KEY,
            "region": "us-east-1",
            "master_key": MASTER_KEY,
            "zerofs_bin": str(ZEROFS),
            "password": "test-password",
            "guard_mode": "rootless",
            "bot_ws_bin": "bot-ws",
        }
        ctl = _load_grailctl()
        args = ctl.build_parser().parse_args(["promote", "--dataset", "races"])
        original_exists = os.path.exists
        with mock.patch.object(ctl, "_prepare_promote", return_value=(True, None)), \
                mock.patch.object(ctl, "_mount_internal", return_value={"ok": True}) as mount, \
                mock.patch.object(ctl.shutil, "which", return_value="fusermount3"), \
                mock.patch.object(ctl.os.path, "exists",
                                  side_effect=lambda path: path == "/dev/fuse" or original_exists(path)), \
                mock.patch.object(ctl.lib, "save_password_session"):
            self.assertEqual(ctl.cmd_promote(args, cfg, {"pitr_enabled": False}), 0)
        self.assertIsNotNone(mount.call_args.kwargs["pre_spawn_hook"])
        ring = self.ring(self.writer_c)
        self.assertEqual(ring["owner_epoch"], 3)
        promoted, _ = owner_store.get_owner("races")
        self.assertEqual((promoted["owner"], promoted["epoch"]), ("writer-c", 3))
        self.assertEqual([e["txg"] for e in ring["entries"]], [1, 2])
        self.assertEqual(self.restore_text(self.writer_c), "txg-two")

    def test_r04_freeze_invalidates_inflight_conditional_ring_put(self):
        self.snapshot(self.writer_a, "txg-one", 1)
        before, old_etag, _ = self.writer_a.read_ring(verify=True)
        prepared = self.writer_b.prepare_ring_handover()
        frozen, frozen_etag, _ = self.writer_b.read_ring(verify=True)
        self.assertTrue(frozen["handover_pending"])
        self.assertNotEqual(old_etag, frozen_etag)

        stale = dict(before)
        stale["head_txg"] = 99
        stale["sha256"] = pitr_lib.compute_canonical_sha256(stale)
        status, _, _ = self.client.request(
            "PUT", self.writer_a.ring_key(),
            pitr_lib.canonical_json_bytes(stale, omit_sha256=False),
            extra_headers={"If-Match": old_etag, "Content-Type": "application/json"},
        )
        self.assertEqual(status, 412)
        with self.assertRaises(pitr_lib.RingConflictError):
            self.writer_a._put_ring_cas(dict(before), old_etag, before)

        self.owner.epoch, self.owner.owner = 2, "writer-b"
        first = self.writer_b.fence_ring_after_handover(2, prepared["handover_id"])
        second = self.writer_b.fence_ring_after_handover(2)
        self.assertGreater(second["generation"], first["generation"])
        final, _, _ = self.writer_b.read_ring(verify=True)
        self.assertEqual([e["txg"] for e in final["entries"]], [1])
        self.assertEqual(final["owner_epoch"], 2)

    def test_r03_repair_requires_confirmation_and_matching_identity_in_both_modes(self):
        registry = Path(self.tmp.name, "registry-template")
        cfg = {
            "registry_dir": str(registry),
            "runtime_dir": str(registry / "runtime"),
            "mount_root": str(registry / "mount"),
            "bucket": "bucket",
            "prefix": "m9",
            "s3_endpoint": self.endpoint,
            "host_id": "writer-a",
            "access_key": ACCESS_KEY,
            "secret_key": SECRET_KEY,
            "region": "us-east-1",
            "master_key": MASTER_KEY,
            "zerofs_bin": str(ZEROFS),
            "password": "test-password",
            "guard_mode": "rootless",
            "_monitor_config": {"known": True},
        }
        s3_epoch.EpochStore(self.client, "m9").promote_epoch("races", "writer-a")
        self.snapshot(self.writer_a, "pitr-baseline", 1)
        self.writer_a.fence_ring_after_handover(2)

        ctl = _load_grailctl()
        for enabled in (False, True):
            with self.subTest(pitr_enabled=enabled):
                registry = Path(self.tmp.name, f"registry-{enabled}")
                mode_cfg = dict(cfg, registry_dir=str(registry),
                                runtime_dir=str(registry / "runtime"),
                                mount_root=str(registry / "mount"))
                binding = ws.WorkspaceBinding(mode_cfg, "races")
                directory = Path(binding.directory)
                directory.mkdir(parents=True)
                ws.write_json_atomic(directory / "pitr-storage.json", binding.backend)
                ws.write_json_atomic(directory / "pitr-reset-gen.json", {"generation": 1})
                ws.write_json_atomic(
                    directory / "pitr-migration.json",
                    {"generation": 1, "backend": binding.backend, "verified": False},
                )
                ws.write_json_atomic(directory / "pitr-enabled.json", {"pitr_enabled": enabled})
                with self.assertRaises(ws.StorageBindingError):
                    binding.check()
                with self.assertRaises(ws.StorageBindingError):
                    binding.check(allow_ring_repair=True)
                args = ctl.build_parser().parse_args(
                    ["pitr-check", "--dataset", "races", "--confirm", "2", "--interval", "0"]
                    + ([] if enabled else ["--include-pitr-off"])
                )
                dataset = {"pitr_enabled": enabled}
                with mock.patch.object(ctl, "_resolve_config", return_value=(mode_cfg, dataset)), \
                        mock.patch.object(ctl, "_emit") as emit:
                    self.assertEqual(ctl.cmd_pitr_check(args, mode_cfg, dataset), 8)
                self.assertTrue(emit.call_args.args[0]["pitr_health"]["confirmed"])
                migration = ws.read_json_safe(str(directory / "pitr-migration.json"))
                self.assertIs(migration["verified"], False)
                self.assertTrue(migration["repair"])
                with self.assertRaises(ws.StorageBindingError):
                    binding.check()
                self.assertEqual(binding.check(allow_ring_repair=True), migration["repair"])
                wrong = ws.WorkspaceBinding(dict(mode_cfg, prefix="different"), "races")
                with self.assertRaises(ws.StorageBindingError):
                    wrong.check(allow_ring_repair=True)
                with self.assertRaises(ws.RetirementUnconfirmed):
                    ws.require_retired({
                        "srv_pid": os.getpid(),
                        "srv_starttime": ws.read_proc_starttime(os.getpid()),
                    })

    def test_promote_refuses_replacement_while_predecessor_is_live(self):
        registry = Path(self.tmp.name, "registry-live-predecessor")
        cfg = {
            "registry_dir": str(registry),
            "runtime_dir": str(registry / "runtime"),
            "mount_root": str(registry / "mount"),
            "bucket": "bucket",
            "prefix": "m9",
            "s3_url": "s3://bucket/m9",
            "s3_endpoint": self.endpoint,
            "host_id": "writer-a",
            "access_key": ACCESS_KEY,
            "secret_key": SECRET_KEY,
            "region": "us-east-1",
            "master_key": MASTER_KEY,
            "zerofs_bin": str(ZEROFS),
            "password": "test-password",
            "guard_mode": "rootless",
            "bot_ws_bin": "bot-ws",
        }
        owner_store = s3_epoch.EpochStore(self.client, "m9")
        owner_store.promote_epoch("races", "writer-a", initial_owner=(None, None))
        spath = Path(cfg["registry_dir"], "workspaces", "races", "state.json")
        spath.parent.mkdir(parents=True)
        predecessor = dict(
            ws.storage_identity(cfg),
            workspace="races",
            host_id="writer-a",
            epoch=1,
            generation=1,
            status="mounted",
            srv_pid=os.getpid(),
            srv_starttime=ws.read_proc_starttime(os.getpid()),
        )
        ws.write_json_atomic(spath, predecessor)

        ctl = _load_grailctl()
        args = ctl.build_parser().parse_args(["promote", "--dataset", "races"])
        original_exists = os.path.exists
        with mock.patch.object(ctl, "_prepare_promote", return_value=(True, None)), \
                mock.patch.object(ctl, "_mount_internal", wraps=ctl._mount_internal) as mount, \
                mock.patch.object(ctl.lib, "stop_local_instance",
                                  side_effect=ws.RetirementUnconfirmed("predecessor is still live")), \
                mock.patch.object(ctl.lib, "ensure_guarded_mountpoint_rootless") as ensure_mount, \
                mock.patch.object(ctl.shutil, "which", return_value="fusermount3"), \
                mock.patch.object(ctl.os.path, "exists",
                                  side_effect=lambda path: path == "/dev/fuse" or original_exists(path)), \
                mock.patch.object(ctl.lib, "save_password_session"):
            with self.assertRaises(ws.RetirementUnconfirmed):
                ctl.cmd_promote(args, cfg, {"pitr_enabled": False})

        mount.assert_called_once()
        ensure_mount.assert_not_called()
        state = ws.read_json_safe(str(spath))
        self.assertEqual(state["srv_pid"], predecessor["srv_pid"])
        self.assertEqual(state["srv_starttime"], predecessor["srv_starttime"])
        self.assertEqual(state["epoch"], predecessor["epoch"])
        self.assertEqual(state["target_epoch"], 2)

    def test_stock_engine_is_the_expected_release(self):
        result = subprocess.run(
            [str(ZEROFS), "--version"], capture_output=True, text=True, timeout=3, check=True
        )
        self.assertIn("2.3.7", result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
