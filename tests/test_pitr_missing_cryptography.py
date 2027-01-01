#!/usr/bin/env python3
"""Missing optional `cryptography` must be reported as pitr_unavailable (exit 3),
not as an internal error or an AES-GCM authentication failure."""
import io
import json
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_pitr_controller_port as base  # noqa: E402

ctl = base.ctl
ctl._pitr_available()
pl = ctl.pitr_lib

NO_CRYPTO = {"cryptography": None, "cryptography.hazmat": None,
             "cryptography.hazmat.primitives": None,
             "cryptography.hazmat.primitives.ciphers": None,
             "cryptography.hazmat.primitives.ciphers.aead": None}


class MissingCryptography(unittest.TestCase):
    def test_encrypt_reports_unavailable(self):
        with mock.patch.dict(sys.modules, NO_CRYPTO):
            with self.assertRaises(pl.PitrUnavailableError) as cm:
                pl._encrypt_blob(b"k" * 32, b"data", b"aad")
        self.assertIn("cryptography", str(cm.exception))

    def test_decrypt_is_not_reported_as_authentication_failure(self):
        blob = pl._encrypt_blob(b"k" * 32, b"data", b"aad")
        with mock.patch.dict(sys.modules, NO_CRYPTO):
            with self.assertRaises(pl.PitrUnavailableError):
                pl._decrypt_blob(b"k" * 32, blob, b"aad")

    def test_real_authentication_failure_is_unchanged(self):
        blob = bytearray(pl._encrypt_blob(b"k" * 32, b"data", b"aad"))
        blob[-1] ^= 0xFF
        with self.assertRaises(pl.VerificationError):
            pl._decrypt_blob(b"k" * 32, bytes(blob), b"aad")

    def run_history(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(sys, "argv", ["grailctl", *argv]), redirect_stdout(out), redirect_stderr(err):
            rc = ctl.main()
        return rc, out.getvalue(), err.getvalue()


class HistoryCommandExitCode(base.ControllerFixture):
    def history(self, *argv):
        args = ctl.build_parser().parse_args(["history", *argv, "--dataset", "vol", "--json"])
        ds = {"id": "vol", "pitr_enabled": True}
        try:
            return ctl.cmd_history(args, self.cfg, ds), None
        except ctl.GrailError as e:
            return e.exit_code, e.reason

    def test_restore_without_cryptography_exits_3(self):
        src = Path(self.root) / "src"
        src.mkdir()
        (src / "state.txt").write_text("v1")
        rc, _ = self.history("snapshot", "--source", str(src), "--no-epoch-check")
        self.assertEqual(rc, 0)
        with mock.patch.dict(sys.modules, NO_CRYPTO):
            rc, reason = self.history("restore", "--at", "txg:1", "--to", str(Path(self.root) / "out"),
                                      "--no-epoch-check")
        self.assertEqual((rc, reason), (3, "pitr_unavailable"))

    def test_snapshot_without_cryptography_exits_3(self):
        src = Path(self.root) / "src2"
        src.mkdir()
        (src / "state.txt").write_text("v1")
        with mock.patch.dict(sys.modules, NO_CRYPTO):
            rc, reason = self.history("snapshot", "--source", str(src), "--no-epoch-check")
        self.assertEqual((rc, reason), (3, "pitr_unavailable"))


if __name__ == "__main__":
    unittest.main()
