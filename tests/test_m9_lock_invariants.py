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

import bot_ws_lib as ws
import r2_usage as usage

LOCKED_RUNTIME = (
    ROOT / "bin" / "grailctl",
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
            for parent in ast.walk(tree):
                for child in ast.iter_child_nodes(parent):
                    parents[child] = parent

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
                    if not isinstance(expr, ast.Call):
                        continue
                    name = ast.unparse(expr.func).split(".")[-1]
                    if name in {"Lock", "RLock", "Semaphore", "BoundedSemaphore"}:
                        violations.append(f"{path.name}:{expr.lineno}: raw synchronization context")

        reconcile = next(
            node for node in ast.walk(trees["grailctl"])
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
        if not any(isinstance(node, ast.Constant) and node.value == 0 for node in ast.walk(workspace_lock)):
            violations.append("bot_ws_lib.py: reconcile history acquisition is not nonblocking")
        self.assertEqual(violations, [])

    def test_reconcile_progresses_while_history_snapshot_holds_lock(self):
        with tempfile.TemporaryDirectory(prefix="m9-history-lock-") as root:
            start = time.monotonic()
            with ws.history_lock(root, "dataset"):
                with ws.workspace_lock(root, "dataset", mode="reconcile", timeout=0.35) as history_locked:
                    self.assertFalse(history_locked)
                    self.assertLess(time.monotonic() - start, 0.2)
                    with self.assertRaises(ws.LockTimeout):
                        with ws.workspace_lock(root, "dataset", mode="fence", timeout=0.02):
                            self.fail("fence acquired a lifecycle lock already held by reconcile")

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
            mountinfo = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
            with ws.workspace_lock(root, "dataset", mode="reconcile") as acquired:
                self.assertTrue(acquired)
            self.assertIsNone(ws.get_mount_info(str(mountpoint)))
            self.assertEqual(Path("/proc/self/mountinfo").read_text(encoding="utf-8"), mountinfo)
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
