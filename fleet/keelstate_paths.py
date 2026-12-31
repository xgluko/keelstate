"""Shared configurable defaults for the Keelstate fleet tools.

Every path can be overridden with an environment variable. Defaults live under the
user's XDG config and state directories, never under a machine-specific path.
"""
from __future__ import annotations

import os
import shutil
from pathlib import Path

FLEET_DIR = Path(__file__).resolve().parent
ROOT_DIR = FLEET_DIR.parent


def config_dir() -> Path:
    if os.environ.get("KEELSTATE_CONFIG_DIR"):
        return Path(os.environ["KEELSTATE_CONFIG_DIR"]).expanduser()
    base = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(base) / "keelstate"


def state_dir() -> Path:
    if os.environ.get("KEELSTATE_STATE_DIR"):
        return Path(os.environ["KEELSTATE_STATE_DIR"]).expanduser()
    base = os.environ.get("XDG_STATE_HOME") or str(Path.home() / ".local" / "state")
    return Path(base) / "keelstate"


def default_config() -> str:
    return os.environ.get("KEELSTATE_CONFIG") or str(config_dir() / "config.json")


def default_manifest() -> str:
    return os.environ.get("KEELSTATE_MANIFEST") or str(config_dir() / "manifest.json")


def default_ctl() -> str:
    if os.environ.get("KEELSTATE_CTL"):
        return os.environ["KEELSTATE_CTL"]
    local = ROOT_DIR / "bin" / "keelstate"
    if local.is_file() and os.access(local, os.X_OK):
        return str(local)
    found = shutil.which("keelstate")
    return found or str(local)


def default_state_file() -> str:
    return os.environ.get("KEELSTATE_SYNC_STATE") or str(state_dir() / "watch-sync.json")


def ledger_globs() -> list:
    raw = os.environ.get("KEELSTATE_LEDGER_GLOBS")
    if raw:
        return [g for g in raw.split(os.pathsep) if g]
    import tempfile
    legacy = Path(tempfile.gettempdir()) / f"grail-state-{os.getuid()}"
    return [str(state_dir() / "*" / "r2_usage.json"), str(state_dir() / "r2_usage.json"),
            str(legacy / "*" / "r2_usage.json")]
