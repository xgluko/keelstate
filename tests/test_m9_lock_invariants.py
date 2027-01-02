#!/usr/bin/env python3
"""Structural and behavioral checks for bounded lifecycle, history and usage locks."""
import ast
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import bot_ws_lib as ws
from mount_guard import MountGuard
import r2_usage as usage

LOCKED_RUNTIME = (
    ROOT / "bin" / "grailctl",
    ROOT / "lib" / "grailctl_cli.py",
    ROOT / "bin" / "bot-ws",
    ROOT / "lib" / "bot_ws_lib.py",
    ROOT / "lib" / "pitr_lib.py",
    ROOT / "lib" / "r2_usage.py",
)


class LockInvariants(unittest.TestCase):
    def test_runtime_lock_primitives_are_bounded(self):
        violations = []
        trees = {}
        for path in LOCKED_RUNTIME:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            trees[path.name] = tree
            parents = {}
            raw_lock_names = set()

            def target_names(target):
                if isinstance(target, ast.Name):
                    return {target.id}
                if isinstance(target, ast.Attribute):
                    return {target.attr}
                if isinstance(target, (ast.Tuple, ast.List)):
                    return set().union(*(target_names(item) for item in target.elts))
                return set()

            for parent in ast.walk(tree):
                for child in ast.iter_child_nodes(parent):
                    parents[child] = parent
                if isinstance(parent, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
                    value = parent.value
                    if not isinstance(value, ast.Call):
                        continue
                    name = ast.unparse(value.func).split(".")[-1]
                    if name not in {"Lock", "RLock", "Semaphore", "BoundedSemaphore"}:
                        continue
                    targets = parent.targets if isinstance(parent, ast.Assign) else [parent.target]
                    raw_lock_names.update(
                        name for target in targets for name in target_names(target)
                    )

            def scope(node):
                current = node
                while current in parents and not isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    current = parents[current]
                return getattr(current, "name", "<module>")

            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                name = ast.unparse(node.func).split(".")[-1]
                where = f"{path.name}:{node.lineno} {scope(node)}"
                keywords = {kw.arg for kw in node.keywords}
                if name in {"bounded_lock", "bounded_mutex"} and "timeout" not in keywords:
                    violations.append(f"{where}: {name} has no timeout")
                if name in {"flock", "lockf"}:
                    if (path.name, scope(node)) != ("bot_ws_lib.py", "bounded_lock") or "LOCK_NB" not in ast.unparse(node):
                        violations.append(f"{where}: potentially blocking {name}")
                if name == "acquire":
                    if (path.name, scope(node)) != ("bot_ws_lib.py", "bounded_mutex") or "timeout" not in keywords:
                        violations.append(f"{where}: potentially blocking acquire")
            for node in ast.walk(tree):
                if not isinstance(node, ast.With):
                    continue
                for item in node.items:
                    expr = item.context_expr
                    if ((isinstance(expr, ast.Name) and expr.id in raw_lock_names)
                            or (isinstance(expr, ast.Attribute) and expr.attr in raw_lock_names)):
                        violations.append(f"{path.name}:{expr.lineno}: named raw synchronization context")
                    if not isinstance(expr, ast.Call):
                        continue
                    name = ast.unparse(expr.func).split(".")[-1]
                    if name in {"Lock", "RLock", "Semaphore", "BoundedSemaphore"}:
                        violations.append(f"{path.name}:{expr.lineno}: raw synchronization context")

        reconcile = next(
            node for node in ast.walk(trees["grailctl_cli.py"])
            if isinstance(node, ast.FunctionDef) and node.name == "cmd_reconcile"
        )
        reconcile_calls = [
            node for node in ast.walk(reconcile)
            if isinstance(node, ast.Call) and ast.unparse(node.func).split(".")[-1] == "workspace_lock"
        ]
        if not any(any(kw.arg == "mode" and isinstance(kw.value, ast.Constant)
                           and kw.value.value == "reconcile" for kw in call.keywords)
                   for call in reconcile_calls):
            violations.append("grailctl: cmd_reconcile does not use reconcile workspace-lock mode")

        workspace_lock = next(
            node for node in ast.walk(trees["bot_ws_lib.py"])
            if isinstance(node, ast.FunctionDef) and node.name == "workspace_lock"
        )
        positional = workspace_lock.args.posonlyargs + workspace_lock.args.args
        defaults = dict(zip(
            (arg.arg for arg in positional[-len(workspace_lock.args.defaults):]),
            workspace_lock.args.defaults,
        ))
        defaults.update(
            (arg.arg, default)
            for arg, default in zip(workspace_lock.args.kwonlyargs, workspace_lock.args.kw_defaults)
            if default is not None
        )
        default_timeout = defaults.get("timeout")
        if not (isinstance(default_timeout, ast.Constant)
                and type(default_timeout.value) in (int, float)
                and default_timeout.value == 60.0):
            violations.append("bot_ws_lib.py: workspace_lock default timeout is not numeric 60 seconds")

        bounded_calls = [
            node for node in ast.walk(workspace_lock)
            if isinstance(node, ast.Call) and ast.unparse(node.func).split(".")[-1] == "bounded_lock"
        ]
        history_timeout = next(
            (kw.value for call in bounded_calls for kw in call.keywords
             if kw.arg == "timeout" and isinstance(kw.value, ast.IfExp)),
            None,
        )
        if not (
            isinstance(history_timeout, ast.IfExp)
            and isinstance(history_timeout.test, ast.Compare)
            and isinstance(history_timeout.test.left, ast.Name)
            and history_timeout.test.left.id == "mode"
            and len(history_timeout.test.ops) == 1
            and isinstance(history_timeout.test.ops[0], ast.Eq)
            and isinstance(history_timeout.test.comparators[0], ast.Constant)
            and history_timeout.test.comparators[0].value == "reconcile"
            and isinstance(history_timeout.body, ast.Constant)
            and type(history_timeout.body.value) in (int, float)
            and history_timeout.body.value == 0
            and isinstance(history_timeout.orelse, ast.Name)
            and history_timeout.orelse.id == "timeout"
        ):
            violations.append("bot_ws_lib.py: reconcile history lock does not receive numeric timeout=0")
        if not any(
            any(kw.arg == "timeout" and isinstance(kw.value, ast.Name)
                and kw.value.id == "timeout" for kw in call.keywords)
            for call in bounded_calls
        ):
            violations.append("bot_ws_lib.py: lifecycle lock does not receive the bounded timeout")
        clamp = next(
            (node for node in ast.walk(workspace_lock)
             if isinstance(node, ast.Assign)
             and any(isinstance(target, ast.Name) and target.id == "timeout"
                     for target in node.targets)
             and isinstance(node.value, ast.Call)
             and ast.unparse(node.value.func).split(".")[-1] == "min"),
            None,
        )
        if not (
            clamp
            and len(clamp.value.args) == 2
            and isinstance(clamp.value.args[0], ast.Name)
            and clamp.value.args[0].id == "timeout"
            and isinstance(clamp.value.args[1], ast.Constant)
            and type(clamp.value.args[1].value) in (int, float)
            and clamp.value.args[1].value == 0.35
        ):
            violations.append("bot_ws_lib.py: reconcile/fence timeout is not capped at 0.35 seconds")
        self.assertEqual(violations, [])

    def test_reconcile_progresses_while_history_snapshot_holds_lock(self):
        with tempfile.TemporaryDirectory(prefix="m9-history-lock-") as root:
            start = time.monotonic()
            with ws.history_lock(root, "dataset"):
                with ws.workspace_lock(root, "dataset", mode="reconcile") as history_locked:
                    self.assertFalse(history_locked)
                    self.assertLess(time.monotonic() - start, 0.2)
                    fence_started = time.monotonic()
                    with self.assertRaises(ws.LockTimeout):
                        with ws.workspace_lock(root, "dataset", mode="fence"):
                            self.fail("fence acquired a lifecycle lock already held by reconcile")
                    fence_elapsed = time.monotonic() - fence_started
                    self.assertGreaterEqual(fence_elapsed, 0.25)
                    self.assertLess(fence_elapsed, 0.7)

    def test_timeout_returns_six_and_usage_spill_is_durable_and_counted_once(self):
        with tempfile.TemporaryDirectory(prefix="m9-usage-lock-") as root:
            _, lock_path = usage._usage_paths(root)
            spill = Path(root, usage._SPILL_NAME)
            with ws.bounded_lock(lock_path, timeout=0):
                started = time.monotonic()
                with self.assertRaises(ws.LockTimeout) as caught:
                    with ws.bounded_lock(lock_path, timeout=0.03):
                        self.fail("contended lock unexpectedly acquired")
                self.assertEqual(caught.exception.exit_code, 6)
                self.assertLess(time.monotonic() - started, 0.5)

                usage.record_ops(root, "dataset", {"class_a": 4, "list": 4})
                self.assertTrue(spill.is_file())
                event = json_load_line(spill)
                self.assertEqual(event["deltas"], {"class_a": 4, "list": 4})
                self.assertEqual(usage.get_month_usage(root, "dataset")["dataset"]["class_a"], 4)

            counts = usage.get_month_usage(root, "dataset")["dataset"]
            self.assertEqual((counts["class_a"], counts["list"]), (4, 4))
            self.assertFalse(spill.exists())

    def test_lock_checks_leave_no_mounts_or_child_processes(self):
        with tempfile.TemporaryDirectory(prefix="m9-no-orphans-") as root:
            mountpoint = Path(root, "mount")
            mountpoint.mkdir()
            guard = MountGuard(root)
            try:
                with ws.workspace_lock(root, "dataset", mode="reconcile") as acquired:
                    self.assertTrue(acquired)
                self.assertIsNone(ws.get_mount_info(str(mountpoint)))
                guard.assert_unchanged(self)
            finally:
                guard.close()
            orphaned = []
            for entry in Path("/proc").iterdir():
                if not entry.name.isdigit():
                    continue
                try:
                    command = (entry / "cmdline").read_bytes()
                    cwd = os.readlink(entry / "cwd")
                except OSError:
                    continue
                if os.fsencode(root) in command or cwd == root or cwd.startswith(root + os.sep):
                    orphaned.append(entry.name)
            self.assertEqual(orphaned, [])


def json_load_line(path):
    with path.open(encoding="utf-8") as stream:
        return json.loads(stream.readline())


if __name__ == "__main__":
    unittest.main(verbosity=2)
