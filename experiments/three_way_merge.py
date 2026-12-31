#!/usr/bin/env python3
"""Reusable 3-way workspace merge engine & OverlayFS delta serializer for ZFS-on-S3 PoC."""
import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def is_text_file(path: str) -> bool:
    try:
        with open(path, "rb") as f:
            data = f.read(65536)
        if b"\x00" in data:
            return False
        data.decode("utf-8")
        return True
    except Exception:
        return False


def entry_state(root: str, rel: str):
    p = os.path.join(root, rel)
    if not os.path.lexists(p):
        return ("missing", None)
    st = os.lstat(p)
    if stat.S_ISLNK(st.st_mode):
        return ("symlink", os.readlink(p))
    if stat.S_ISDIR(st.st_mode):
        return ("dir", None)
    if stat.S_ISREG(st.st_mode):
        return ("file", sha256_file(p))
    return ("other", oct(st.st_mode))


def collect_paths(root: str) -> set:
    paths = set()
    if not os.path.exists(root):
        return paths
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        rel_dir = os.path.relpath(dirpath, root)
        if rel_dir != ".":
            paths.add(rel_dir)
        for d in dirnames:
            full = os.path.join(dirpath, d)
            if os.path.islink(full):
                paths.add(os.path.relpath(full, root))
        for fn in filenames:
            full = os.path.join(dirpath, fn)
            paths.add(os.path.relpath(full, root))
    return paths


def detect_renames(base_states: dict, branch_states: dict) -> dict:
    """Return {old_rel: new_rel} for deleted files whose exact hash reappeared as a new file."""
    deleted_by_hash = {}
    added_by_hash = {}
    for p, st in base_states.items():
        if st[0] == "file" and branch_states.get(p, ("missing", None))[0] == "missing":
            deleted_by_hash.setdefault(st[1], []).append(p)
    for p, st in branch_states.items():
        if st[0] == "file" and base_states.get(p, ("missing", None))[0] == "missing":
            added_by_hash.setdefault(st[1], []).append(p)
    renames = {}
    for h, old_paths in deleted_by_hash.items():
        new_paths = added_by_hash.get(h, [])
        if len(old_paths) == 1 and len(new_paths) == 1:
            renames[old_paths[0]] = new_paths[0]
    return renames


def copy_entry(src_root: str, dst_root: str, rel: str):
    src = os.path.join(src_root, rel)
    dst = os.path.join(dst_root, rel)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    if os.path.lexists(dst):
        if os.path.isdir(dst) and not os.path.islink(dst):
            shutil.rmtree(dst)
        else:
            os.unlink(dst)
    st = os.lstat(src)
    if stat.S_ISLNK(st.st_mode):
        os.symlink(os.readlink(src), dst)
    elif stat.S_ISDIR(st.st_mode):
        os.makedirs(dst, exist_ok=True)
    elif stat.S_ISREG(st.st_mode):
        shutil.copy2(src, dst)


def merge_three_way(base_dir: str, branch_a_dir: str, branch_b_dir: str, out_dir: str) -> dict:
    os.makedirs(out_dir, exist_ok=True)
    all_paths = sorted(collect_paths(base_dir) | collect_paths(branch_a_dir) | collect_paths(branch_b_dir))

    base_st = {p: entry_state(base_dir, p) for p in all_paths}
    a_st = {p: entry_state(branch_a_dir, p) for p in all_paths}
    b_st = {p: entry_state(branch_b_dir, p) for p in all_paths}

    renames_a = detect_renames(base_st, a_st)
    renames_b = detect_renames(base_st, b_st)

    conflicts = []
    auto_merged_text = []
    applied_from_a = []
    applied_from_b = []
    unchanged = []
    rename_handled = set()

    # Check rename conflicts first
    for old_p, new_a in renames_a.items():
        # Did B modify, delete, or rename old_p differently?
        if old_p in renames_b and renames_b[old_p] != new_a:
            conflicts.append({
                "type": "rename_conflict",
                "path": old_p,
                "branch_a_new_path": new_a,
                "branch_b_new_path": renames_b[old_p],
            })
            rename_handled.update([old_p, new_a, renames_b[old_p]])
        elif b_st[old_p] != base_st[old_p] and old_p not in renames_b:
            conflicts.append({
                "type": "rename_modify_conflict",
                "path": old_p,
                "branch_a_new_path": new_a,
                "branch_b_state": b_st[old_p][0],
            })
            rename_handled.update([old_p, new_a])

    for old_p, new_b in renames_b.items():
        if old_p in rename_handled:
            continue
        if a_st[old_p] != base_st[old_p] and old_p not in renames_a:
            conflicts.append({
                "type": "rename_modify_conflict",
                "path": old_p,
                "branch_b_new_path": new_b,
                "branch_a_state": a_st[old_p][0],
            })
            rename_handled.update([old_p, new_b])

    # Process directories first, then files/symlinks
    for p in all_paths:
        if p in rename_handled:
            # Copy conflicting variants as sidecars if present
            if a_st[p][0] == "file":
                copy_entry(branch_a_dir, out_dir, p)
            elif b_st[p][0] == "file":
                copy_entry(branch_b_dir, out_dir, p)
            continue

        sb, sa, sc = base_st[p], a_st[p], b_st[p]

        # Skip pure dirs if children will create them, unless empty dir created
        if sa == sc:
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            unchanged.append(p)
            continue

        if sa == sb:
            # Only B changed
            if sc[0] != "missing":
                copy_entry(branch_b_dir, out_dir, p)
            applied_from_b.append(p)
            continue

        if sc == sb:
            # Only A changed
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            applied_from_a.append(p)
            continue

        # Both A and B diverged from base and from each other!
        if sa[0] == "missing" or sc[0] == "missing":
            conflicts.append({
                "type": "modify_delete",
                "path": p,
                "base_state": sb[0],
                "branch_a_state": sa[0],
                "branch_b_state": sc[0],
            })
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            elif sc[0] != "missing":
                copy_entry(branch_b_dir, out_dir, p)
            continue

        if sa[0] != sc[0]:
            conflicts.append({
                "type": "type_conflict",
                "path": p,
                "branch_a_state": sa[0],
                "branch_b_state": sc[0],
            })
            continue

        if sa[0] == "file" and sc[0] == "file":
            pa = os.path.join(branch_a_dir, p)
            pb = os.path.join(branch_b_dir, p)
            pbase = os.path.join(base_dir, p)
            if is_text_file(pa) and is_text_file(pb) and (sb[0] != "file" or is_text_file(pbase)):
                with tempfile.NamedTemporaryFile(delete=False) as tf:
                    empty_base = tf.name
                try:
                    base_arg = pbase if sb[0] == "file" else empty_base
                    res = subprocess.run(
                        ["git", "merge-file", "-p", "-L", "branch-A", "-L", "base", "-L", "branch-B", pa, base_arg, pb],
                        capture_output=True
                    )
                    dst = os.path.join(out_dir, p)
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    with open(dst, "wb") as f:
                        f.write(res.stdout)
                    if res.returncode == 0:
                        auto_merged_text.append(p)
                    else:
                        conflicts.append({
                            "type": "content_conflict",
                            "path": p,
                            "conflict_hunks": res.returncode,
                            "branch_a_sha256": sa[1],
                            "branch_b_sha256": sc[1],
                        })
                finally:
                    if os.path.exists(empty_base):
                        os.unlink(empty_base)
            else:
                conflicts.append({
                    "type": "binary_conflict",
                    "path": p,
                    "branch_a_sha256": sa[1],
                    "branch_b_sha256": sc[1],
                })
                # Save both sidecars for agent resolution
                dst_base = os.path.join(out_dir, p)
                os.makedirs(os.path.dirname(dst_base), exist_ok=True)
                shutil.copy2(pa, dst_base + ".branch-a")
                shutil.copy2(pb, dst_base + ".branch-b")
        else:
            conflicts.append({
                "type": "other_conflict",
                "path": p,
                "branch_a_state": sa,
                "branch_b_state": sc,
            })

    return {
        "applied_from_a": applied_from_a,
        "applied_from_b": applied_from_b,
        "auto_merged_text": auto_merged_text,
        "unchanged_count": len(unchanged),
        "conflicts": conflicts,
        "clean": len(conflicts) == 0,
    }


def fsync_tree(root: str):
    for dirpath, _, filenames in os.walk(root):
        for fn in filenames:
            p = os.path.join(dirpath, fn)
            if not os.path.islink(p):
                fd = os.open(p, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        dfd = os.open(dirpath, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)


def export_overlay_upper(upper_dir: str, dest_delta_dir: str) -> dict:
    """Serialize an OverlayFS upperdir (files + 0:0 char whiteouts + opaque dirs) to a portable ZeroFS dir."""
    files_dir = os.path.join(dest_delta_dir, "files")
    if os.path.exists(files_dir):
        shutil.rmtree(files_dir)
    os.makedirs(files_dir, exist_ok=True)

    whiteouts = []
    opaque_dirs = []
    exported_files = []

    for dirpath, dirnames, filenames in os.walk(upper_dir, followlinks=False):
        rel_dir = os.path.relpath(dirpath, upper_dir)
        # Check opaque dir xattr
        try:
            val = os.getxattr(dirpath, b"trusted.overlay.opaque")
            if val == b"y" and rel_dir != ".":
                opaque_dirs.append(rel_dir)
        except OSError:
            pass
        if rel_dir != ".":
            os.makedirs(os.path.join(files_dir, rel_dir), exist_ok=True)

        for fn in filenames:
            src = os.path.join(dirpath, fn)
            rel = os.path.relpath(src, upper_dir)
            st = os.lstat(src)
            if stat.S_ISCHR(st.st_mode) and os.major(st.st_rdev) == 0 and os.minor(st.st_rdev) == 0:
                whiteouts.append(rel)
            elif stat.S_ISLNK(st.st_mode):
                dst = os.path.join(files_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                os.symlink(os.readlink(src), dst)
                exported_files.append(rel)
            elif stat.S_ISREG(st.st_mode):
                dst = os.path.join(files_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(src, dst)
                exported_files.append(rel)

    manifest = {
        "whiteouts": sorted(whiteouts),
        "opaque_dirs": sorted(opaque_dirs),
        "files": sorted(exported_files),
    }
    mpath = os.path.join(dest_delta_dir, "delta_manifest.json")
    with open(mpath, "w") as f:
        json.dump(manifest, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    fsync_tree(dest_delta_dir)
    return manifest


def restore_overlay_upper(src_delta_dir: str, upper_dir: str, use_sudo: bool = True) -> dict:
    """Reconstruct an OverlayFS upperdir (including 0:0 whiteout char devices) from a portable ZeroFS delta dir."""
    os.makedirs(upper_dir, exist_ok=True)
    mpath = os.path.join(src_delta_dir, "delta_manifest.json")
    with open(mpath) as f:
        manifest = json.load(f)

    files_dir = os.path.join(src_delta_dir, "files")
    if os.path.exists(files_dir):
        for dirpath, dirnames, filenames in os.walk(files_dir, followlinks=False):
            rel_dir = os.path.relpath(dirpath, files_dir)
            if rel_dir != ".":
                os.makedirs(os.path.join(upper_dir, rel_dir), exist_ok=True)
            for fn in filenames:
                src = os.path.join(dirpath, fn)
                rel = os.path.relpath(src, files_dir)
                dst = os.path.join(upper_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                if os.path.islink(src):
                    os.symlink(os.readlink(src), dst)
                else:
                    shutil.copy2(src, dst)

    for rel_w in manifest.get("whiteouts", []):
        wpath = os.path.join(upper_dir, rel_w)
        os.makedirs(os.path.dirname(wpath), exist_ok=True)
        if os.path.lexists(wpath):
            os.unlink(wpath)
        if use_sudo:
            subprocess.run(["sudo", "-n", "mknod", wpath, "c", "0", "0"], check=True)
        else:
            os.mknod(wpath, stat.S_IFCHR | 0o600, os.makedev(0, 0))

    for rel_o in manifest.get("opaque_dirs", []):
        opath = os.path.join(upper_dir, rel_o)
        os.makedirs(opath, exist_ok=True)
        if use_sudo:
            subprocess.run(["sudo", "-n", "setfattr", "-n", "trusted.overlay.opaque", "-v", "y", opath], check=False)
    return manifest


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--branch-a", required=True)
    ap.add_argument("--branch-b", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--manifest", required=True)
    args = ap.parse_args()
    res = merge_three_way(args.base, args.branch_a, args.branch_b, args.out)
    with open(args.manifest, "w") as f:
        json.dump(res, f, indent=2)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
