#!/usr/bin/env python3
"""grailctl marks transient storage failures during promote with "transient": true."""
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pitr_controller_port import ControllerFixture, ctl  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import pitr_lib  # noqa: E402


class PromoteTransientMarker(ControllerFixture):
    def promote_error(self, ds=None):
        with self.assertRaises(ctl.GrailError) as caught:
            ctl.cmd_promote(self.args, self.cfg, ds or {"pitr_enabled": True})
        return caught.exception

    def ring_fence_raises(self, exc):
        store = mock.Mock()
        store.fence_ring_after_handover.side_effect = exc
        return mock.patch.object(ctl, "_ring_store", return_value=store)

    def test_cas_timeout_is_marked_transient(self):
        err = ctl.s3_epoch.S3RemoteTimeoutError("S3 network/timeout error on PUT owner: timed out")
        with mock.patch.object(ctl.s3_epoch.EpochStore, "promote_epoch", side_effect=err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (5, "epoch_promote_failed"))
        self.assertIs(e.extra.get("transient"), True)

    def test_cas_corrupt_owner_record_is_marked_transient_storage(self):
        err = ctl.s3_epoch.S3RemoteTimeoutError("Corrupted owner record JSON for 'vol': x")
        with mock.patch.object(ctl.s3_epoch.EpochStore, "promote_epoch", side_effect=err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (5, "epoch_promote_failed"))
        self.assertIs(e.extra.get("transient"), True)

    def test_cas_access_denied_is_not_marked(self):
        err = ctl.s3_epoch.S3AuthError("S3 access denied (HTTP 403) writing owner record for 'vol'")
        with mock.patch.object(ctl.s3_epoch.EpochStore, "promote_epoch", side_effect=err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (3, "epoch_promote_failed"))
        self.assertNotIn("transient", e.extra)

    def test_cas_conflict_is_not_marked(self):
        err = ctl.s3_epoch.EpochConflictError("lost CAS")
        with mock.patch.object(ctl.s3_epoch.EpochStore, "promote_epoch", side_effect=err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (4, "epoch_promote_failed"))
        self.assertNotIn("transient", e.extra)

    def test_ring_fence_network_timeout_is_marked_transient(self):
        err = ctl.s3_epoch.S3RemoteTimeoutError("S3 network/timeout error on GET ring.json: timed out")
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (6, "pitr_ring_fence_failed"))
        self.assertIs(e.extra.get("transient"), True)

    def test_ring_fence_http_503_is_marked_transient(self):
        err = pitr_lib._pitr_http_error("Failed to read ring.json (HTTP 503): busy", 503)
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (6, "pitr_ring_fence_failed"))
        self.assertIs(e.extra.get("transient"), True)

    def test_ring_fence_http_403_is_not_marked(self):
        err = pitr_lib._pitr_http_error("Failed to read ring.json (HTTP 403): denied", 403)
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (6, "pitr_ring_fence_failed"))
        self.assertNotIn("transient", e.extra)

    def test_ring_fence_refusal_is_not_marked(self):
        err = pitr_lib.PitrError("PITR ring fence refused: ring belongs to another active handover")
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (6, "pitr_ring_fence_failed"))
        self.assertNotIn("transient", e.extra)

    def test_ring_fence_corrupt_ring_is_not_marked(self):
        err = pitr_lib.RingCorruptError("handover fence refused: ring.json failed integrity verification")
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (6, "pitr_ring_fence_failed"))
        self.assertNotIn("transient", e.extra)

    def test_ring_fenced_to_newer_epoch_stays_epoch_fenced(self):
        err = pitr_lib.EpochFencedError("ring owner_epoch=9 > target_epoch=3")
        with self.ring_fence_raises(err):
            e = self.promote_error()
        self.assertEqual((e.exit_code, e.reason), (4, "epoch_fenced"))
        self.assertNotIn("transient", e.extra)

    def test_mount_failure_cause_classification(self):
        err = ctl.s3_epoch.S3RemoteTimeoutError("S3 network/timeout error on GET: timed out")
        wrapped = RuntimeError("zerofs exited")
        wrapped.__cause__ = err
        self.assertTrue(ctl._transient_storage_cause(wrapped))
        self.assertFalse(ctl._transient_storage_cause(RuntimeError("fuse mount failed: timeout")))

    def test_emitted_json_carries_transient_field(self):
        err = ctl.s3_epoch.S3RemoteTimeoutError("S3 network/timeout error on GET ring.json: timed out")
        with self.ring_fence_raises(err):
            e = self.promote_error()
        payload = {"ok": False, "error": str(e), "exit_code": e.exit_code, "reason": e.reason}
        payload.update(e.extra)
        self.assertIs(payload["transient"], True)

    def test_suppressed_storage_context_does_not_mark_permanent_failure(self):
        permanent = RuntimeError("ring refused")
        permanent.__context__ = ctl.s3_epoch.S3RemoteTimeoutError("timed out")
        permanent.__suppress_context__ = True
        self.assertFalse(ctl._transient_storage_cause(permanent))
        implicit = RuntimeError("ring refused")
        implicit.__context__ = ctl.s3_epoch.S3RemoteTimeoutError("timed out")
        self.assertTrue(ctl._transient_storage_cause(implicit))


if __name__ == "__main__":
    unittest.main()
