#!/usr/bin/env python3
"""Privileged helper: hand a root-owned Keelstate ZFS dataset root to the unprivileged caller.

Started via sudo -n when the ZFS runner uses sudo. Everything happens in this one process on
one O_NOFOLLOW|O_DIRECTORY descriptor, so no path swap between checks can redirect the chown:

1. open(mnt, O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC); symlinks and non-directories are refused.
2. fstat: the directory must be owned by root; another user's directory is never taken over.
3. The descriptor must be the root of a mounted filesystem (mnt_id in fdinfo -> mountinfo entry
   whose mount root is "/" and whose type is zfs, mounted exactly at mnt).
4. That mount's source must be the expected dataset, and the dataset must carry Keelstate
   markers (org.keelstate:schema and org.keelstate:dataset == dataset id), i.e. Keelstate created it.
5. os.fchown(fd, uid, gid).

argv: <mountpoint> <dataset_path> <dataset_id> <uid> <gid>. Prints one JSON line.
"""
from __future__ import annotations

import json
import os
import stat
import subprocess
import sys


def done(ok, reason, **extra):
    sys.stdout.write(json.dumps({"ok": ok, "reason": reason, **extra}) + "\n")
    sys.exit(0 if ok else 1)


def unescape(s):
    for a, b in (("\\040", " "), ("\\011", "\t"), ("\\012", "\n"), ("\\134", "\\")):
        s = s.replace(a, b)
    return s


def claim_mountpoint(argv):
    """Run all descriptor-bound claim checks and return (ok, reason, extra)."""
    if len(argv) != 6:
        return False, "usage", {}
    mnt, ds_path, ds_id = argv[1], argv[2], argv[3]
    try:
        uid, gid = int(argv[4]), int(argv[5])
    except ValueError:
        return False, "usage", {}
    if uid < 0 or gid < 0:
        return False, "usage", {}
    if os.geteuid() != 0:
        return False, "not_root", {}
    try:
        fd = os.open(mnt, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as e:
        return False, "open_refused", {"errno": e.errno}
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode):
            return False, "not_directory", {}
        if st.st_uid not in (0, uid):
            return False, "owned_by_other_user", {"owner_uid": st.st_uid}
        try:
            with open("/proc/self/fdinfo/%d" % fd) as f:
                mnt_id = next(l.split()[1] for l in f if l.startswith("mnt_id:"))
        except (OSError, StopIteration):
            return False, "no_mnt_id", {}
        entry = None
        try:
            with open("/proc/self/mountinfo") as f:
                for line in f:
                    left, _, right = line.rstrip("\n").partition(" - ")
                    lf, rf = left.split(), right.split()
                    if lf and lf[0] == mnt_id and len(lf) >= 5 and len(rf) >= 2:
                        entry = (unescape(lf[3]), unescape(lf[4]), rf[0], unescape(rf[1]))
                        break
        except OSError:
            return False, "mount_not_found", {}
        if entry is None:
            return False, "mount_not_found", {}
        root, mp, fstype, source = entry
        if fstype != "zfs" or root != "/" or os.path.normpath(mp) != os.path.normpath(mnt) or source != ds_path:
            return False, "not_dataset_root_mount", {"fstype": fstype, "source": source}
        try:
            r = subprocess.run(
                ["zfs", "get", "-Hp", "-o", "property,value", "org.keelstate:schema,org.keelstate:dataset", ds_path],
                capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30,
            )
        except (OSError, subprocess.TimeoutExpired):
            return False, "zfs_get_failed", {}
        props = dict(l.split("\t", 1) for l in r.stdout.splitlines() if "\t" in l) if r.returncode == 0 else {}
        if props.get("org.keelstate:schema") in (None, "-", "") or props.get("org.keelstate:dataset") != ds_id:
            return False, "not_keelstate_dataset", {}
        cur_uid = os.fstat(fd).st_uid
        if cur_uid == uid:
            return True, "already_owned", {}
        if cur_uid != 0:
            return False, "owner_changed", {}
        os.fchown(fd, uid, gid)
        return True, "claimed", {}
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def main():
    ok, reason, extra = claim_mountpoint(sys.argv)
    done(ok, reason, **extra)


if __name__ == "__main__":
    main()
