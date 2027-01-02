#!/usr/bin/env python3
"""Put a Keelstate tree into a defined Python bytecode-cache state.

usage: cachestate.py TREE cached|nocache

cached : remove every __pycache__, then precompile the CLI launchers and lib/*.py.
         bin/grailctl is extensionless and is compiled through SourceFileLoader,
         which is how bin/keelstate loads it.
nocache: remove every __pycache__.

Both states are applied identically to every compared tree, so the sides are
symmetric. Benchmark runs set PYTHONDONTWRITEBYTECODE=1, so the state applied
here is the state the measured commands actually run with.
"""
import os
import shutil
import sys
from importlib.machinery import SourceFileLoader
from pathlib import Path

STATES = ("cached", "nocache")
LAUNCHERS = ("bin/grailctl", "bin/keelstate", "bin/bot-ws", "bin/keelstate-history")


def cli_python():
    """The interpreter that bin/keelstate runs with: python3 from PATH (shebang env -S python3 -S)."""
    import shutil as _sh
    return _sh.which("python3")


def apply(tree, state):
    """Apply the state with bytecode caches inside the tree, never under PYTHONPYCACHEPREFIX."""
    saved_env = os.environ.pop("PYTHONPYCACHEPREFIX", None)
    saved_prefix = sys.pycache_prefix
    sys.pycache_prefix = None
    try:
        return _apply(tree, state)
    finally:
        sys.pycache_prefix = saved_prefix
        if saved_env is not None:
            os.environ["PYTHONPYCACHEPREFIX"] = saved_env


def source_modules(tree):
    """Modules the cached state precompiles, as cache-independent names (bin/grailctl, lib/x)."""
    tree = Path(tree).resolve()
    mods = [rel for rel in LAUNCHERS if (tree / rel).is_file()]
    mods += [str(p.relative_to(tree))[:-3] for p in sorted((tree / "lib").glob("*.py"))]
    return sorted(mods)


def cached_files(tree):
    tree = Path(tree).resolve()
    return sorted(str(p.relative_to(tree)) for p in tree.rglob("__pycache__/*")
                  if p.is_file() and ".git" not in p.parts)


def _apply(tree, state):
    """Apply `state` to `tree` and return a description of the resulting state."""
    if state not in STATES:
        raise ValueError("state must be cached or nocache")
    tree = Path(tree).resolve()
    for d in sorted(tree.rglob("__pycache__")):
        if ".git" not in d.parts:
            shutil.rmtree(d)
    compiled = []
    if state == "cached":
        old = sys.dont_write_bytecode
        sys.dont_write_bytecode = False
        try:
            targets = [tree / rel for rel in LAUNCHERS] + sorted((tree / "lib").glob("*.py"))
            for t in targets:
                if t.is_file():
                    name = "precompile_" + t.name.replace("-", "_").replace(".", "_")
                    SourceFileLoader(name, str(t)).get_code(name)
                    compiled.append(str(t.relative_to(tree)))
        finally:
            sys.dont_write_bytecode = old
    files = cached_files(tree)
    return dict(requested=state, cached_files=len(files), files=files, precompiled=compiled,
                python_cache_tag=sys.implementation.cache_tag)


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    try:
        info = apply(sys.argv[1], sys.argv[2])
    except ValueError as exc:
        sys.exit(str(exc))
    print(Path(sys.argv[1]).resolve(), info["requested"], info["cached_files"], "cached files")


if __name__ == "__main__":
    main()
