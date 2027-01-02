"""Scope mount-leak assertions to mounts and commands belonging to one test."""
import os
from pathlib import Path
import re
import shlex
import sys

_active = []
_installed = False


def _decode(value):
    return re.sub(re.escape(chr(92)) + r"([0-7]{3})", lambda m: chr(int(m.group(1), 8)), value)


def _within(path, root):
    return path == root or path.startswith(root.rstrip("/") + "/")


def _audit(event, args):
    if not _active:
        return
    if event == "subprocess.Popen":
        command, cwd = args[1], args[2]
    elif event in ("os.exec", "os.posix_spawn"):
        command, cwd = args[1], None
    elif event == "os.system":
        command, cwd = args[0], None
    else:
        return
    for guard in list(_active):
        guard._record(command, cwd)


class MountGuard:
    def __init__(self, root):
        global _installed
        self.roots = {os.path.abspath(root), os.path.realpath(root)}
        self.paths = set()
        self.sources = set()
        self.before = self._read()
        if not _installed:
            sys.addaudithook(_audit)
            _installed = True
        _active.append(self)

    @staticmethod
    def _read():
        entries = []
        text = Path("/proc/self/mountinfo").read_text(encoding="utf-8", errors="surrogateescape")
        for line in text.splitlines():
            left, sep, right = line.partition(" - ")
            if not sep:
                raise AssertionError(f"Malformed mountinfo entry: {line}")
            a, b = left.split(), right.split()
            entries.append((line, _decode(a[4]), _decode(b[1]), _decode(right)))
        return entries

    def _record(self, command, cwd):
        if isinstance(command, (str, bytes, os.PathLike)):
            text = os.fsdecode(command)
            try:
                argv = shlex.split(text)
            except ValueError:
                argv = text.split()
        else:
            argv = [os.fsdecode(x) for x in command]
        base = os.fsdecode(cwd) if cwd is not None else os.getcwd()
        candidates = []
        for i, arg in enumerate(argv):
            name = os.path.basename(arg)
            following = argv[i + 1:]
            if arg == "mount" and len(following) >= 2 and following[0].startswith("unix:"):
                self.sources.add(following[0])
                candidates.append(following[1])
                break
            if name in ("fusermount", "fusermount3", "umount"):
                candidates.extend(x for x in following if not x.startswith("-"))
                break
            if name == "mount" and (i == 0 or os.path.basename(argv[0]) == "sudo"):
                operands = [x for x in following if not x.startswith("-")]
                if operands:
                    candidates.append(operands[-1])
                break
        for candidate in candidates:
            path = os.path.normpath(os.path.join(base, candidate))
            self.paths.update((path, os.path.realpath(path)))

    def _child_mount_targets(self):
        processes = {}
        for p in Path("/proc").iterdir():
            if p.name.isdigit():
                try:
                    stat = (p / "stat").read_text(errors="replace")
                    processes[int(p.name)] = int(stat[stat.rfind(")") + 2:].split()[1])
                except OSError:
                    continue
        descendants = {os.getpid()}
        while True:
            added = {pid for pid, ppid in processes.items() if ppid in descendants} - descendants
            if not added:
                break
            descendants.update(added)
        descendants.discard(os.getpid())
        targets = set()
        for pid in descendants:
            try:
                argv = [os.fsdecode(x) for x in Path(f"/proc/{pid}/cmdline").read_bytes().split(bytes([0])) if x]
            except OSError:
                continue
            for i, arg in enumerate(argv):
                if arg == "mount" and i + 2 < len(argv) and argv[i + 1].startswith("unix:"):
                    targets.update((argv[i + 1], os.path.abspath(argv[i + 2])))
        return targets

    def _relevant(self, entry):
        _, mountpoint, source, right = entry
        if mountpoint in self.paths or source in self.sources:
            return True
        if any(_within(mountpoint, root) for root in self.roots):
            return True
        if source.startswith("unix:") and any(_within(source[5:], root) for root in self.roots):
            return True
        # Overlay mounts identify their backing directories in filesystem options.
        return any(re.search(re.escape(root) + r"(?=$|[/,;:])", right) for root in self.roots)

    def assert_unchanged(self, case):
        try:
            children = self._child_mount_targets()
            after = self._read()
            before_lines = {e[0] for e in self.before}
            for entry in after:
                if entry[0] not in before_lines and (entry[1] in children or entry[2] in children):
                    self.paths.add(entry[1])
            case.assertEqual(
                [e[0] for e in after if self._relevant(e)],
                [e[0] for e in self.before if self._relevant(e)],
                "Test left behind or changed its own mounts",
            )
        finally:
            self.close()

    def close(self):
        if self in _active:
            _active.remove(self)
