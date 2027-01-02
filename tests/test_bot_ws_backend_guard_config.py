"""bot-ws must honour ks_backend_guard from the config file (env GRAIL_KS_BACKEND_GUARD still wins)."""
import importlib.machinery
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import bot_ws_lib  # noqa: E402


def load_bot_ws():
    loader = importlib.machinery.SourceFileLoader("bot_ws_cli_under_test", str(ROOT / "bin" / "bot-ws"))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def guard_enabled(cfg):
    # Same expression bin/bot-ws uses for mount/handover.
    raw = os.environ.get("GRAIL_KS_BACKEND_GUARD", cfg.get("ks_backend_guard"))
    return raw is True or str(raw or "").strip().lower() in ("1", "true", "yes", "on")


class BotWsGuardConfigTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self._saved = {k: os.environ.get(k) for k in ("GRAIL_KS_BACKEND_GUARD", "BOT_WS_CONFIG")}
        os.environ.pop("GRAIL_KS_BACKEND_GUARD", None)
        os.environ.pop("BOT_WS_CONFIG", None)

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def cfg_file(self, data):
        p = Path(self.tmp.name) / "cfg.json"
        p.write_text(json.dumps(data))
        return str(p)

    def load(self, data):
        return bot_ws_lib.load_config(config_path=self.cfg_file(data),
                                      state_dir_override=self.tmp.name,
                                      runtime_dir_override=self.tmp.name)

    def test_config_true_enables_guard(self):
        self.assertTrue(guard_enabled(self.load({"ks_backend_guard": True})))

    def test_config_string_values(self):
        for v in ("true", "1", "yes", " ON "):
            self.assertTrue(guard_enabled(self.load({"ks_backend_guard": v})), v)
        for v in ("false", "0", "off", ""):
            self.assertFalse(guard_enabled(self.load({"ks_backend_guard": v})), v)

    def test_absent_or_false_keeps_guard_off(self):
        self.assertFalse(guard_enabled(self.load({})))
        self.assertFalse(guard_enabled(self.load({"ks_backend_guard": False})))

    def test_env_overrides_config(self):
        os.environ["GRAIL_KS_BACKEND_GUARD"] = "0"
        self.assertFalse(guard_enabled(self.load({"ks_backend_guard": True})))
        os.environ["GRAIL_KS_BACKEND_GUARD"] = "1"
        self.assertTrue(guard_enabled(self.load({"ks_backend_guard": False})))

    def test_bot_ws_load_cfg_passes_value_through(self):
        mod = load_bot_ws()
        args = type("A", (), {"config": self.cfg_file({"ks_backend_guard": True}),
                              "state_dir": self.tmp.name, "runtime_dir": self.tmp.name})()
        self.assertIs(mod.load_cfg(args).get("ks_backend_guard"), True)
        src = (ROOT / "bin" / "bot-ws").read_text()
        self.assertIn('os.environ.get("GRAIL_KS_BACKEND_GUARD", cfg.get("ks_backend_guard"))', src)


if __name__ == "__main__":
    unittest.main()
