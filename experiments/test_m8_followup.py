#!/usr/bin/env python3
"""Regression checks for review follow-ups after council F-01..F-06 (fencing branch)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json
import os
import sys
import tempfile

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "lib"))
import bot_ws_lib as lib

results = {}

def case(name, fn):
    try:
        fn()
        results[name] = "PASS"
        print(f"[PASS] {name}")
    except Exception as e:
        results[name] = f"FAIL: {e}"
        print(f"[FAIL] {name}: {e}")

def t_parse():
    assert lib.parse_valid_owner_record({"owner": "h1", "epoch": 2}) == ("h1", 2)
    for bad in (
        None,
        {},
        {"owner": "", "epoch": 1},
        {"owner": "h1", "epoch": True},
        {"owner": "h1", "epoch": 1.5},
        {"owner": "h1", "epoch": "2"},
        {"owner": "h1", "epoch": 0},
        {"owner": "h1", "epoch": -3},
        {"owner": 5, "epoch": 1},
    ):
        assert lib.parse_valid_owner_record(bad) is None, bad

def t_compat_ours():
    d = _proc.mkdtemp()
    link = os.path.join(d, "zerofs.toml")
    os.symlink("c-aaaa1111.toml", link)
    assert lib.unlink_compat_symlink_if_ours(link, "c-aaaa1111.toml") is True
    assert not os.path.lexists(link)

def t_compat_successor():
    d = _proc.mkdtemp()
    link = os.path.join(d, "zerofs.toml")
    os.symlink("c-bbbb2222.toml", link)
    assert lib.unlink_compat_symlink_if_ours(link, "c-aaaa1111.toml") is False
    assert os.path.islink(link) and os.readlink(link) == "c-bbbb2222.toml"

def t_compat_legacy_regular():
    d = _proc.mkdtemp()
    link = os.path.join(d, "zerofs.toml")
    with open(link, "w") as f:
        f.write("legacy")
    assert lib.unlink_compat_symlink_if_ours(link, "c-aaaa1111.toml") is False
    assert os.path.isfile(link) and not os.path.islink(link)
    assert open(link).read() == "legacy"

def t_botws_exec():
    assert os.access(os.path.join(WT, "bin", "bot-ws"), os.X_OK)

case("FU-01_strict_owner_record", t_parse)
case("FU-02_compat_symlink_removed_if_ours", t_compat_ours)
case("FU-03_compat_symlink_successor_preserved", t_compat_successor)
case("FU-04_compat_legacy_regular_file_preserved", t_compat_legacy_regular)
case("FU-05_bot_ws_executable", t_botws_exec)

ok = all(v == "PASS" for v in results.values())
print(json.dumps({"ok": ok, "results": results}, indent=2))
sys.exit(0 if ok else 1)
