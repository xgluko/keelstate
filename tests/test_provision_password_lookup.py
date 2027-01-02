#!/usr/bin/env python3
"""provision-password lookup behavior, using only a fake password-manager executable."""
import hashlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import grailctl_cli as cli

FAKE = r'''
import json, os, sys
from pathlib import Path
root = Path(__file__).resolve().parent
args = sys.argv[1:]
with open(root / "calls", "a") as f:
    f.write((args[0] if args else "") + "\n")
store = root / "items.json"
items = json.loads(store.read_text()) if store.exists() else []
if args[0] == "find":
    mode = (root / "mode").read_text()
    if mode != "ok":
        sys.stderr.write("simulated lookup failure\n")
        sys.exit(int(mode))
    vault = args[args.index("--vault") + 1]
    title = args[-1]
    for it in items:
        if it["vault"] == vault and title.lower() in it["title"].lower():
            print(f"{vault}\tlogin\t{it['title']}")
    sys.exit(0)
if args[:4] == ["cli", "item", "create", "login"]:
    tpl = json.loads(Path(args[args.index("--from-template") + 1]).read_text())
    items.append({"vault": args[args.index("--vault-name") + 1], **{k: tpl[k] for k in ("title", "password")}})
    store.write_text(json.dumps(items))
    sys.exit(0)
sys.exit(99)
'''


class ProvisionPasswordLookup(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory(prefix="ks-pp-fake-")
        self.addCleanup(self.td.cleanup)
        self.root = Path(self.td.name)
        self.fake = self.root / "pp"
        self.fake.write_text('#!' + sys.executable + chr(10) + FAKE)
        self.fake.chmod(0o755)
        (self.root / "mode").write_text("ok")
        self.cfg = {"pp_bin": str(self.fake), "pp_vault": "test-vault", "runtime_dir": str(self.root / "runtime")}
        self.args = SimpleNamespace(vault=None, dataset="agent-a", item_name=None)

    def items(self):
        p = self.root / "items.json"
        return json.loads(p.read_text()) if p.exists() else []

    def calls(self):
        p = self.root / "calls"
        return p.read_text().splitlines() if p.exists() else []

    def provision(self):
        self.assertEqual(self.cfg["pp_bin"], str(self.root / "pp"))
        captured = {}
        original_hash = hashlib.sha256

        class RecordingDigest:
            def __init__(self, data):
                self.data = data
                self.digest = original_hash(data)

            def hexdigest(self):
                value = self.digest.hexdigest()
                captured["digest"] = (self.data, value)
                return value

        def readback(pp_bin, vault, title, runtime_dir):
            self.assertEqual(pp_bin, str(self.fake))
            pw = next(i["password"] for i in self.items() if i["title"] == title and i["vault"] == vault)
            if "digest" not in captured:
                # Existing items only report a digest prefix; verification concerns the read-back length.
                return "existing-item-readback", len(pw)
            # Reuse the digest computed by the CLI itself for the newly generated password.
            generated, digest = captured["digest"]
            self.assertEqual(pw, generated.decode())
            return digest, len(pw)
        with (mock.patch.dict(os.environ, {"PATH": str(self.root)}),
             mock.patch.object(cli, "hashlib", SimpleNamespace(sha256=RecordingDigest)),              mock.patch.object(cli, "_pp_readback_sha256", side_effect=readback),              mock.patch.object(cli, "_emit") as emit):
            rc = cli.cmd_provision_password(self.args, self.cfg, {})
            return rc, emit.call_args[0][0]

    def seed(self):
        item = {"vault": "test-vault", "title": "grail-zerofs-agent-a", "password": "synthetic-test-password"}
        (self.root / "items.json").write_text(json.dumps([item]))
        return [item]

    def test_failed_lookup_does_not_create_an_item(self):
        for existing in (True, False):
            for code in ("1", "3"):
                with self.subTest(existing=existing, code=code):
                    self.seed() if existing else (self.root / "items.json").unlink(missing_ok=True)
                    before = self.items()
                    (self.root / "calls").unlink(missing_ok=True)
                    (self.root / "mode").write_text(code)
                    with self.assertRaises(cli.GrailError) as cm:
                        self.provision()
                    self.assertEqual(cm.exception.reason, "pp_lookup_failed")
                    self.assertEqual(cm.exception.exit_code, 3)
                    self.assertEqual(self.calls(), ["find"])
                    self.assertTrue(self.items() == before)

    def test_absent_item_is_created_once(self):
        rc, out = self.provision()
        self.assertEqual(rc, 0)
        self.assertTrue(out["created"])
        rc, out = self.provision()
        self.assertEqual(rc, 0)
        self.assertFalse(out["created"])
        self.assertTrue(out["existed"])
        self.assertEqual(self.calls(), ["find", "cli", "find"])
        self.assertEqual(len(self.items()), 1)

    def test_existing_item_is_reused(self):
        before = self.seed()
        rc, out = self.provision()
        self.assertEqual(rc, 0)
        self.assertTrue(out["existed"])
        self.assertEqual(self.calls(), ["find"])
        self.assertTrue(self.items() == before)


if __name__ == "__main__":
    unittest.main()
