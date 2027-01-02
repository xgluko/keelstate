#!/usr/bin/env python3
"""promote resolves an owner.json CAS that committed before its response was lost,
even when the first read-back of owner.json fails too."""
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pitr_controller_port import ControllerFixture, ctl  # noqa: E402

TIMEOUT = ctl.s3_epoch.S3RemoteTimeoutError


class AmbiguousPromoteReadback(ControllerFixture):
    def setUp(self):
        super().setUp()
        self.assertEqual(ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True}), 0)
        self.patch(ctl.s3_epoch.time, "sleep")
        self.epoch_before = self.store.get_owner("vol")[0]["epoch"]

    def owner(self):
        return self.store.get_owner("vol")[0]

    def inject(self, failed_reads, commit=True, foreign_after=False, fail_puts=99):
        orig = self.objects.request
        st = {"put": False, "reads": 0, "puts": 0}

        def req(method, key, body=b"", extra_headers=None):
            if method == "PUT" and key == self.owner_key and st["puts"] >= fail_puts:
                return orig(method, key, body, extra_headers)
            if method == "PUT" and key == self.owner_key:
                st["puts"] += 1
                if commit:
                    orig(method, key, body, extra_headers)
                if foreign_after:
                    self.store.promote_epoch("vol", "b")
                st["put"] = True
                raise TIMEOUT("S3 network/timeout error on PUT owner: timed out")
            if method == "GET" and key == self.owner_key and st["put"] and st["reads"] < failed_reads:
                st["reads"] += 1
                raise TIMEOUT("S3 network/timeout error on GET owner: timed out")
            return orig(method, key, body, extra_headers)

        self.objects.request = req
        return st

    def promote(self):
        try:
            return ctl.cmd_promote(self.args, self.cfg, {"pitr_enabled": True}), None
        except ctl.GrailError as e:
            return e.exit_code, e

    def test_committed_put_with_failed_first_readback_succeeds(self):
        self.inject(failed_reads=2)
        rc, err = self.promote()
        self.assertEqual(rc, 0, err)
        owner = self.owner()
        self.assertEqual(owner["epoch"], self.epoch_before + 1)
        state = ctl.lib.read_json_safe(self.path)
        self.assertEqual(state["epoch"], owner["epoch"])
        self.assertEqual(state["promoting_id"], owner["promote_id"])

    def test_uncommitted_put_with_failed_first_readback_retries_cas(self):
        self.inject(failed_reads=1, commit=False, fail_puts=1)
        rc, err = self.promote()
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.owner()["epoch"], self.epoch_before + 1)

    def test_persistent_readback_failure_still_reports_error(self):
        self.inject(failed_reads=10**6)
        rc, err = self.promote()
        self.assertEqual((rc, err.reason), (5, "epoch_promote_failed"))
        import json
        self.assertEqual(json.loads(self.objects.data[self.owner_key][2])["epoch"], self.epoch_before + 1)

    def test_foreign_promote_after_ambiguous_put_is_conflict(self):
        self.inject(failed_reads=1, foreign_after=True, fail_puts=1)
        rc, err = self.promote()
        self.assertEqual(rc, 4, err)
        self.assertEqual(self.owner()["owner"], "b")


if __name__ == "__main__":
    unittest.main()
