#!/usr/bin/env python3
"""Every tests/test_*.py must run in CI or be explicitly excluded with a reason.

Run: python3 tests/test_ci_coverage.py
"""
import os
import re
import shlex
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Map "tests/test_name.py" to the reason CI does not run it.
EXCLUDED = {
    "tests/test_zfs_backend_integration.py": "live OpenZFS lab test (skips without KS_ZFS_LIVE_TEST); run on a Linux host with OpenZFS",
    "tests/test_zfs_phase3_integration.py": "live OpenZFS lab test requiring zpool and root; run on a Linux host with OpenZFS",
    "tests/test_zfs_round6_integration.py": "live OpenZFS lab test requiring zpool and root; run on a Linux host with OpenZFS",
}

PYTHON = re.compile(r"python(?:3(?:\.\d+)?)?")
DURATION = re.compile(r"\d+(?:\.\d+)?[smhd]?")
FALSE_CONDITIONS = {"false", "${{ false }}"}


def indent(line):
    return len(line) - len(line.lstrip(" "))


def yaml_key(line):
    """Return (key, value) for a mapping line, allowing the dash that starts a list item."""
    s = line.strip()
    if s.startswith("- "):
        s = s[2:].lstrip()
    m = re.match(r"([A-Za-z_][\w-]*)\s*:\s*(.*)$", s)
    if not m:
        return None
    return m.group(1), m.group(2).strip()


def unquote(value):
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        return value[1:-1]
    return value


def strip_yaml_comment(value):
    return re.split(r"\s+#", value, maxsplit=1)[0].strip()


def workflow_scripts(workflow):
    """Yield shell scripts from enabled steps of a GitHub workflow (standard library only)."""
    lines = workflow.splitlines()
    # Split into steps: list items under a job's "steps:" key.
    in_jobs = False
    steps_indent = None
    jobs = {}
    current_job = None
    for i, line in enumerate(lines):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        n = indent(line)
        if n == 0:
            in_jobs = line.strip() == "jobs:"
            current_job = None
            steps_indent = None
            continue
        if not in_jobs:
            continue
        if n == 2:
            current_job = line.strip().rstrip(":")
            jobs.setdefault(current_job, {"disabled": False, "steps": []})
            steps_indent = None
            continue
        if current_job is None:
            continue
        job = jobs[current_job]
        if n == 4:
            steps_indent = n if line.strip() == "steps:" else None
            kv = yaml_key(line)
            if kv and disabled(*kv):
                job["disabled"] = True
            continue
        if steps_indent is not None and line.strip().startswith("- ") and n == 6:
            job["steps"].append([])
        if steps_indent is not None and job["steps"]:
            job["steps"][-1].append(line)
    for job in jobs.values():
        if job["disabled"]:
            continue
        for step in job["steps"]:
            off = False
            scripts = []
            i = 0
            while i < len(step):
                line = step[i]
                n = indent(line)
                top = n == 8 or (i == 0 and n == 6)
                if i == 0:
                    n = re.match(r" *- +", line).end()
                kv = yaml_key(line) if top or i == 0 else None
                if kv:
                    key, value = kv
                    if disabled(key, value):
                        off = True
                    if key == "run":
                        if re.fullmatch(r"[|>][+-]?\d*[+-]?(?:\s+#.*)?", value):
                            body = []
                            i += 1
                            while i < len(step) and indent(step[i]) > n:
                                body.append(step[i].strip())
                                i += 1
                            # Folded scalars join plain lines into a single shell command.
                            scripts.append((" " if value.startswith(">") else "\n").join(body))
                            continue
                        scripts.append(unquote(strip_yaml_comment(value)))
                i += 1
            if not off:
                yield from scripts


def disabled(key, value):
    value = unquote(strip_yaml_comment(value))
    return (key == "if" and value in FALSE_CONDITIONS) or (
        key == "continue-on-error" and value in {"true", "${{ true }}"}
    )


def executed_tests(workflow, root):
    """Test files executed by python3 tests/test_*.py commands in the workflow."""
    root = Path(root)
    tests = {p.relative_to(root).as_posix() for p in (root / "tests").rglob("test_*.py")}
    found = set()
    for script in workflow_scripts(workflow):
        script = script.replace("\\\n", " ")
        for line in script.splitlines():
            lexer = shlex.shlex(line, posix=True, punctuation_chars=";&|")
            lexer.whitespace_split = True
            lexer.commenters = "#"
            try:
                tokens = list(lexer)
            except ValueError:
                continue
            # A test whose failure is ignored by || does not gate CI.
            if "||" in tokens:
                continue
            commands = [[]]
            for t in tokens:
                if t in {";", ";;", "&&", "&", "|"}:
                    commands.append([])
                else:
                    commands[-1].append(t)
            for cmd in commands:
                while cmd and (cmd[0] in {"do", "then", "else", "exec"} or re.fullmatch(r"[A-Z_][A-Z0-9_]*=.*", cmd[0])):
                    cmd = cmd[1:]
                if cmd and cmd[0] == "timeout":
                    cmd = cmd[1:]
                    while cmd and (cmd[0].startswith("-") or DURATION.fullmatch(cmd[0])):
                        cmd = cmd[1:]
                if len(cmd) < 2 or not PYTHON.fullmatch(cmd[0]):
                    continue
                target = cmd[1][2:] if cmd[1].startswith("./") else cmd[1]
                # Python runs only the first script; further arguments are not executed.
                # A glob can expand to several files, so count only literal paths.
                if any(c in target for c in "*?[]"):
                    continue
                if target in tests:
                    found.add(target)
    return found


def check(root, workflow=None, excluded=None):
    root = Path(root)
    if workflow is None:
        workflow = (root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    if excluded is None:
        excluded = EXCLUDED
    tests = {p.relative_to(root).as_posix() for p in (root / "tests").rglob("test_*.py") if p.is_file()}
    run = executed_tests(workflow, root)
    problems = []
    for t in sorted(tests - run - set(excluded)):
        problems.append(
            f"{t}: not run by .github/workflows/ci.yml; add `python3 {t}` to a CI step "
            "or add it to EXCLUDED in tests/test_ci_coverage.py with a reason"
        )
    for t, reason in sorted(excluded.items()):
        if not isinstance(reason, str) or not reason.strip():
            problems.append(f"{t}: CI exclusion needs a non-empty reason")
        if t not in tests:
            problems.append(f"{t}: excluded from CI but the test file does not exist")
        if t in run:
            problems.append(f"{t}: both run in CI and excluded; remove the exclusion")
    return problems


def wf(*commands, extra=""):
    body = "".join(f"          {c}\n" for c in commands)
    return "name: CI\njobs:\n  checks:\n    runs-on: ubuntu-24.04\n    steps:\n      - name: Tests\n" + extra + "        run: |\n" + body


class CICoverageTests(unittest.TestCase):
    def test_repository_tests_run_in_ci_or_are_excluded(self):
        self.assertEqual(check(ROOT), [])

    def fixture(self, *names):
        tmp = tempfile.TemporaryDirectory(prefix="ci-coverage-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "tests").mkdir()
        for name in names:
            p = root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("")
        return root

    def test_new_unregistered_test_fails(self):
        root = self.fixture("tests/test_a.py", "tests/test_new.py", "tests/sub/test_nested.py")
        problems = check(root, wf("python3 tests/test_a.py"), {})
        self.assertEqual(len(problems), 2, problems)
        self.assertTrue(problems[0].startswith("tests/sub/test_nested.py:"), problems)
        self.assertTrue(problems[1].startswith("tests/test_new.py:"), problems)

    def test_explicit_exclusion_requires_reason(self):
        root = self.fixture("tests/test_a.py")
        self.assertEqual(check(root, wf(), {"tests/test_a.py": "requires a live bucket"}), [])
        for reason in ("", "   ", None):
            self.assertTrue(any("reason" in p for p in check(root, wf(), {"tests/test_a.py": reason})))

    def test_stale_or_redundant_exclusions_fail(self):
        root = self.fixture("tests/test_a.py")
        self.assertEqual(len(check(root, wf("python3 tests/test_a.py"), {"tests/test_a.py": "old"})), 1)
        self.assertEqual(len(check(root, wf("python3 tests/test_a.py"), {"tests/test_gone.py": "old"})), 1)

    def test_mentions_that_do_not_execute_do_not_count(self):
        root = self.fixture("tests/test_a.py")
        for command in (
            "# python3 tests/test_a.py",
            "echo python3 tests/test_a.py",
            "python3 -m py_compile tests/test_a.py",
            "python3 tests/test_a.py || true",
        ):
            with self.subTest(command=command):
                self.assertEqual(executed_tests(wf(command), root), set())
        named = wf("true").replace("- name: Tests", "- name: python3 tests/test_a.py")
        self.assertEqual(executed_tests(named, root), set())

    def test_folded_block_is_one_command(self):
        root = self.fixture("tests/test_a.py", "tests/test_b.py")
        folded = wf("python3 tests/test_a.py", "python3 tests/test_b.py").replace("run: |", "run: >")
        self.assertEqual(executed_tests(folded, root), {"tests/test_a.py"})
        literal = wf("python3 tests/test_a.py", "python3 tests/test_b.py")
        self.assertEqual(executed_tests(literal, root), {"tests/test_a.py", "tests/test_b.py"})

    def test_disabled_step_starting_with_run_block(self):
        root = self.fixture("tests/test_a.py")
        lines = ["jobs:", "  checks:", "    steps:", "      - run: |", "          python3 tests/test_a.py"]
        self.assertEqual(executed_tests("\n".join(lines), root), {"tests/test_a.py"})
        disabled_step = lines + ["        if: false"]
        self.assertEqual(executed_tests("\n".join(disabled_step), root), set())

    def test_disabled_steps_and_jobs_do_not_count(self):
        root = self.fixture("tests/test_a.py")
        for extra in ("        if: false\n", "        continue-on-error: true\n"):
            self.assertEqual(executed_tests(wf("python3 tests/test_a.py", extra=extra), root), set())
        job = wf("python3 tests/test_a.py").replace("    runs-on:", "    if: false\n    runs-on:")
        self.assertEqual(executed_tests(job, root), set())

    def test_supported_execution_forms_count(self):
        root = self.fixture("tests/test_a.py", "tests/test_b.py")
        expected = {"tests/test_a.py"}
        inline = "jobs:\n  checks:\n    steps:\n      - run: python3 tests/test_a.py\n"
        self.assertEqual(executed_tests(inline, root), expected)
        self.assertEqual(executed_tests(wf("timeout -k 10 600 python3 tests/test_a.py"), root), expected)
        self.assertEqual(executed_tests(wf("echo ok && python3 ./tests/test_a.py # a"), root), expected)
        self.assertEqual(executed_tests(wf("python3 tests/test_*.py"), root), set())
        self.assertEqual(executed_tests(wf("python3 tests/test_a.py tests/test_b.py"), root), expected)


if __name__ == "__main__":
    unittest.main()
