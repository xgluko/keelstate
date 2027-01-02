#!/usr/bin/env python3
"""Key-management fixes K1, K2, K3, K5 and cipher validation (synthetic keys only)."""
import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import os
import tempfile
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

from test_zfs_backend_unit import FakeZfsRunner  # noqa: E402
from backends import (  # noqa: E402
    BackendAuthError, BackendConfigError, LocalZfsEpochAuthority, ZfsReplicator, ZfsStorageBackend,
)

MK = b"0123456789abcdef0123456789abcdef"
WRONG = b"WRONG-KEY-WRONG-KEY-WRONG-KEY!!!"


class Base(unittest.TestCase):
    cfg = {"encryption": {"enabled": True, "cipher": "aes-256-gcm", "kdf": "hkdf-v1"}}

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-zfs-keys-")
        self.runner = FakeZfsRunner(pool="ks_unit")
        self.storage = self.mk_storage(self.cfg)

    def mk_storage(self, cfg):
        return ZfsStorageBackend(runner=self.runner, epoch_authority=LocalZfsEpochAuthority(os.path.join(self.tmp, "reg")),
                                 pool="ks_unit", parent_dataset="bots", mount_root=os.path.join(self.tmp, "mnt"), zfs_cfg=cfg)

    def promote(self, ds="bot-a"):
        rec, _ = self.storage.epoch_authority.promote_epoch(ds, "host-1")
        self.storage.promote_mount(ds, "host-1", rec["epoch"], rec["promote_id"], MK)
        return rec


class TestK1RawFromSource(Base):
    def test_encrypted_source_is_raw_even_if_policy_disabled(self):
        self.promote()
        src = self.storage.dataset_path("bot-a")
        self.storage.encryption_enabled = False
        repl = ZfsReplicator(src_runner=self.runner, dst_runner=self.runner)
        self.assertEqual(self.runner.datasets[src]["encryption"], "aes-256-gcm")
        self.assertTrue(repl.source_send_raw(src))

    def test_plain_source_is_not_raw(self):
        self.runner.datasets["ks_unit/plain"] = {"encryption": "off"}
        repl = ZfsReplicator(src_runner=self.runner, dst_runner=self.runner)
        self.assertFalse(repl.source_send_raw("ks_unit/plain"))

    def test_unreadable_source_fails_closed(self):
        repl = ZfsReplicator(src_runner=self.runner, dst_runner=self.runner)
        with self.assertRaises(Exception):
            repl.source_send_raw("ks_unit/missing")

    def test_call_sites_do_not_use_policy(self):
        lib = Path(__file__).resolve().parent.parent / "lib" / "backends"
        for f in ("zfs_group.py", "zfs_repl.py"):
            self.assertNotIn("raw=self.src_storage.encryption_enabled", (lib / f).read_text(), f)


class TestK2MissingVerifier(Base):
    def _strip_verifier(self):
        ds = self.storage.dataset_path("bot-a")
        self.runner.datasets[ds].pop("org.keelstate:key_verifier", None)
        return ds

    def test_wrong_key_rejected_without_verifier_when_loaded(self):
        self.promote()
        ds = self._strip_verifier()
        self.assertEqual(self.runner.datasets[ds]["keystatus"], "available")
        with self.assertRaises(BackendAuthError):
            self.storage.validate_key("bot-a", WRONG)

    def test_correct_key_accepted_without_verifier(self):
        self.promote()
        self._strip_verifier()
        self.assertTrue(self.storage.validate_key("bot-a", MK))

    def test_promote_wrong_key_rejected_without_verifier(self):
        rec = self.promote()
        self._strip_verifier()
        with self.assertRaises(BackendAuthError):
            self.storage._ensure_key_loaded("bot-a", self.storage.dataset_path("bot-a"), WRONG)


class TestK3UnloadOnUnmount(Base):
    def test_unmount_unloads_key_by_default(self):
        rec = self.promote()
        ds = self.storage.dataset_path("bot-a")
        um = self.storage.unmount("bot-a", "host-1", rec["epoch"])
        self.assertTrue(um["key_unloaded"])
        self.assertEqual(self.runner.datasets[ds]["keystatus"], "unavailable")

    def test_opt_out_keeps_key(self):
        rec = self.promote()
        um = self.storage.unmount("bot-a", "host-1", rec["epoch"], unload_key=False)
        self.assertFalse(um["key_unloaded"])

    def test_promote_after_unmount_reloads_key(self):
        rec = self.promote()
        self.storage.unmount("bot-a", "host-1", rec["epoch"])
        pm = self.storage.promote_mount("bot-a", "host-1", rec["epoch"], rec["promote_id"], MK)
        self.assertEqual(self.runner.datasets[self.storage.dataset_path("bot-a")]["keystatus"], "available")


class TestCipherValidation(Base):
    def test_cipher_off_rejected(self):
        with self.assertRaises(BackendConfigError):
            self.mk_storage({"encryption": {"enabled": True, "cipher": "off"}})

    def test_unknown_cipher_rejected(self):
        with self.assertRaises(BackendConfigError):
            self.mk_storage({"encryption": {"enabled": True, "cipher": "rot13"}})

    def test_default_ok(self):
        self.assertEqual(self.mk_storage({}).encryption_cipher, "aes-256-gcm")


if __name__ == "__main__":
    unittest.main()
