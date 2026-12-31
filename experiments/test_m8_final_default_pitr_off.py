#!/usr/bin/env python3
"""m8-final: with default settings (pitr_enabled omitted) promote, handover, flush and reconcile must not touch PITR objects,
and Class A must equal the cost2 baseline (first promote 294, handover to second host 27)."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import json
import os
import sys
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import test_m8_pitr_v1c as T  # noqa: E402

BASELINE_FIRST_PROMOTE_CLASS_A = 294
BASELINE_HANDOVER_CLASS_A = 27


class DefaultPitrOff(unittest.TestCase):
    def setUp(self):
        self.t = T.PendingHandover("test_pitr_off_crash_mid_handover_does_not_block_next_handover_or_snapshot")
        self.t.setUp()
        self.hosts = []

    def tearDown(self):
        for h in self.hosts:
            try:
                self.t.ctl(["unmount", "--config", h[0], "--r2-config", h[0], "--dataset", "ds1", "--force", "--json"], h[1])
            except Exception:
                pass
        self.t.tearDown()

    def call(self, h, cmd, *args, ok=True):
        rc, out, err = self.t.ctl([cmd, "--config", h[0], "--r2-config", h[0], "--dataset", "ds1", *args, "--json"], h[1])
        if ok and rc:
            raise AssertionError(f"{cmd} rc={rc} {out} {err}")
        return rc, out

    def class_a(self, h):
        _, st = self.call(h, "status")
        return int(st["r2_usage"]["total"]["class_a"])

    def pitr_objects(self):
        out = []
        for dp, _, fn in os.walk(self.t.s3_dir):
            for name in fn:
                rel = os.path.relpath(os.path.join(dp, name), self.t.s3_dir)
                if "/pitr/" in "/" + rel:
                    out.append(rel)
        return sorted(out)

    def mount_path(self, h):
        cfg = json.load(open(h[0]))
        return os.path.join(cfg["mount_root"], "ds1")

    def test_default_handover_and_flush_do_not_touch_pitr_and_match_baseline_class_a(self):
        a = self.t.host("host-a", False)  # pitr_enabled omitted from dataset config
        b = self.t.host("host-b", False)
        self.hosts = [a, b]
        self.call(a, "promote", "--profile", "mirror")
        time.sleep(0.5)
        first = self.class_a(a)
        with open(os.path.join(self.mount_path(a), "a.txt"), "w") as f:
            f.write("default-a\n")
        self.call(a, "flush")
        self.call(a, "unmount")
        self.assertEqual(self.pitr_objects(), [], "PITR objects created with default settings")

        self.call(b, "promote", "--profile", "mirror")
        time.sleep(0.5)
        handover = self.class_a(b)
        self.call(b, "reconcile", "--autostart")
        with open(os.path.join(self.mount_path(b), "b.txt"), "w") as f:
            f.write("default-b\n")
        self.call(b, "flush")
        self.call(b, "unmount")
        pitr_after = self.pitr_objects()

        result = {"first_promote_class_a": first, "handover_class_a": handover, "pitr_objects": pitr_after}
        print("DEFAULT_PITR_OFF " + json.dumps(result), flush=True)
        self.assertEqual(pitr_after, [], "PITR objects created by default handover/flush/reconcile")
        self.assertEqual(first, BASELINE_FIRST_PROMOTE_CLASS_A, result)
        self.assertEqual(handover, BASELINE_HANDOVER_CLASS_A, result)

    def test_default_config_resolves_pitr_disabled(self):
        a = self.t.host("host-a", False)
        self.hosts = [a]
        ds = json.load(open(a[0]))["datasets"][0]
        self.assertNotIn("pitr_enabled", ds)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)
