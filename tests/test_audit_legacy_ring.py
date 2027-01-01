#!/usr/bin/env python3
"""Promotion compatibility with owners that predate the pitr_ring field."""
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

from test_pitr_controller_port import ControllerFixture, ctl


class LegacyRing(ControllerFixture):
    def setUp(self):
        super().setUp()
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.other = dict(self.cfg, host_id="b", registry_dir=root, runtime_dir=root, mount_root=root)
        self.ring_key = "base/pitr/vol/ring.json"
        self.assertNotIn("pitr_ring", self.store.get_owner("vol")[0])

    def promote_off(self, cfg, expected_gets):
        start = len(self.objects.calls)
        self.assertEqual(ctl.cmd_promote(self.args, cfg, {"pitr_enabled": False}), 0)
        hook = self.mount.call_args.kwargs["pre_spawn_hook"]
        if hook:
            hook()
        calls = self.objects.calls[start:]
        self.assertEqual(calls.count(("GET", self.ring_key)), expected_gets)
        return self.store.get_owner("vol")[0]

    def test_legacy_takeover_rejects_inflight_snapshot(self):
        writer = self.ring()
        src = Path(self.root, "src")
        src.mkdir()
        note = src / "note"
        note.write_text("committed")
        writer.snapshot(str(src))
        before, tag, _ = writer.read_ring()
        request = self.objects.request

        def interleave(method, key, body=b"", extra_headers=None):
            if method == "PUT" and key == self.ring_key:
                # The old writer has checked its lease but has yet to send its CAS.
                self.objects.request = request
                owner = self.promote_off(self.other, 1)
                self.assertIs(owner["pitr_ring"], True)
                self.assertEqual((owner["owner"], owner["epoch"]), ("b", 2))
            return request(method, key, body, extra_headers)

        self.objects.request = interleave
        note.write_text("stale")
        with self.assertRaises(ctl.pitr_lib.RingConflictError):
            writer.snapshot(str(src))
        after, new_tag, warnings = writer.read_ring()
        self.assertFalse(warnings)
        self.assertNotEqual(new_tag, tag)
        self.assertEqual(after["owner_epoch"], 2)
        self.assertEqual(after["entries"], before["entries"])

    def test_legacy_missing_ring_is_probed_once(self):
        self.assertIs(self.promote_off(self.other, 1)["pitr_ring"], False)
        self.assertIs(self.promote_off(self.cfg, 0)["pitr_ring"], False)
        self.assertNotIn(self.ring_key, self.objects.data)

    def test_cold_promote_and_handover_skip_ring(self):
        del self.objects.data[self.owner_key]
        self.assertIs(self.promote_off(self.cfg, 0)["pitr_ring"], False)
        self.assertIs(self.promote_off(self.other, 0)["pitr_ring"], False)
        self.assertNotIn(self.ring_key, self.objects.data)

    def test_promote_preserves_owner_extensions(self):
        fields = {"future": {"versions": [1, 2]}, "flag": False, "pitr_ring": True}
        self.store.promote_epoch("vol", "a", extra_fields=fields)
        self.store.promote_epoch("vol", "b")
        owner, _ = self.store.get_owner("vol")
        self.assertEqual((owner["owner"], owner["epoch"]), ("b", 3))
        for key, value in fields.items():
            self.assertEqual(owner[key], value)

    def test_signaled_ring_without_cryptography(self):
        self.store.promote_epoch("vol", "a", extra_fields={"pitr_ring": True})
        writer = self.ring()
        writer.fence_ring_after_handover(2)
        self.other.pop("master_key")
        with mock.patch.dict(sys.modules, {"cryptography": None}), \
                mock.patch.object(ctl, "pitr_lib", None), \
                mock.patch.object(ctl, "_pitr_available", return_value=False) as available:
            owner = self.promote_off(self.other, 1)
            available.assert_not_called()
        self.assertIs(owner["pitr_ring"], True)
        self.assertEqual(writer.read_ring()[0]["owner_epoch"], 3)

    def test_activation_marker_follows_owner_cas(self):
        marker = self.path.with_name("pitr-enabled.json")
        ds = {"pitr_enabled": True}
        with mock.patch.object(ctl.s3_epoch.EpochStore, "promote_epoch",
                               side_effect=ctl.s3_epoch.EpochConflictError("lost CAS")):
            with self.assertRaises(ctl.GrailError) as caught:
                ctl.cmd_promote(self.args, self.cfg, ds)
        self.assertEqual(caught.exception.reason, "epoch_promote_failed")
        self.assertFalse(marker.exists())
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, ds), 0)
        self.assertEqual(ctl.lib.read_json_safe(marker), {"dataset": "vol"})


if __name__ == "__main__":
    unittest.main()
