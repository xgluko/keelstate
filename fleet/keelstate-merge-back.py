#!/usr/bin/env python3
"""keelstate-merge-back.py — Three-way merge-back of staged standby changes into live directories.

Safety guards (hardened after an external model review):
  - Dry-run by default: touches ZERO live files unless --apply is explicitly passed.
  - Mandatory staging completeness: requires .grail-receipt.json, .grail-current.json, AND
    pull-back-summary.json (ok=True) with non-empty matching dataset_id & generation_id
    (unless --allow-unverified-stage is explicitly passed for scratch testing).
  - Path traversal protection: rejects any rel_path with '..', absolute paths, or resolved
    targets escaping the dataset's live root or backup_dir.
  - SQLite WAL/journal awareness: detects non-empty -wal or -journal on LIVE or STANDBY,
    only skips -wal/-shm sidecars belonging to known SQLite DBs, and re-verifies live SHA-256
    and WAL state right before every --apply mutation (closing TOCTOU window).
  - Active-writer guard: scans /proc/*/fd (reporting any unreadable other-UID PIDs) and blocks
    --apply if active writers exist unless --allow-active-writers is passed.
  - Refuses --apply when conflicts or unmapped files exist unless --partial-apply is passed.
  - Atomic file replacement via temp file + fsync + os.replace(), preserving live file mode.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import keelstate_paths as _kp  # noqa: E402

DEFAULT_MANIFEST = _kp.default_manifest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def is_safe_rel(rel: str) -> bool:
    if not rel or rel.startswith("/") or "\x00" in rel:
        return False
    parts = rel.replace("\\", "/").split("/")
    return all(p not in ("", ".", "..") for p in parts)


def ensure_contained(base: Path, target: Path) -> bool:
    try:
        br = os.path.realpath(str(base))
        tr = os.path.realpath(str(target))
        return tr == br or tr.startswith(br.rstrip(os.sep) + os.sep)
    except OSError:
        return False


def build_source_entries(ds: Dict[str, Any]) -> List[Tuple[str, Path, bool]]:
    """Return sorted (dest_rel, live_path, is_sqlite) longest-prefix-first."""
    entries: List[Tuple[str, Path, bool]] = []
    for s in ds.get("sources", []):
        dr = (s.get("dest_rel") or s.get("dest") or os.path.basename(s["path"].rstrip("/"))).strip("/")
        entries.append((dr, Path(s["path"]), False))
    for d in ds.get("sqlite_dbs", []):
        dr = (d.get("dest_rel") or "").strip("/")
        if dr:
            entries.append((dr, Path(d["source"]), True))
    entries.sort(key=lambda x: len(x[0]), reverse=True)
    return entries


def map_rel_to_live(rel: str, entries: List[Tuple[str, Path, bool]]) -> Tuple[Optional[Path], bool, Optional[Path]]:
    if not is_safe_rel(rel):
        return None, False, None
    rel = rel.strip("/")
    for dr, sp, is_db in entries:
        if rel == dr:
            return sp, is_db, sp.parent if sp.is_file() or not sp.exists() else sp
        if rel.startswith(dr + "/"):
            cand = sp / rel[len(dr) + 1:]
            if not ensure_contained(sp, cand):
                return None, False, None
            return cand, is_db, sp
    return None, False, None


def has_nonempty_wal_or_journal(db_path: Path) -> bool:
    for suf in ("-wal", "-journal"):
        p = Path(str(db_path) + suf)
        try:
            if p.is_file() and p.stat().st_size > 0:
                return True
        except OSError:
            return True
    return False


def sqlite_integrity_ok(db_path: Path) -> bool:
    try:
        c = sqlite3.connect(Path(os.path.abspath(str(db_path))).as_uri() + "?mode=ro", uri=True)
        res = c.execute("PRAGMA integrity_check").fetchone()
        c.close()
        return bool(res and res[0] == "ok")
    except Exception:
        return False


def detect_active_writers(target_paths: List[Path]) -> Tuple[List[Dict[str, Any]], int]:
    """Scan /proc/*/fd for processes holding open FDs on target_paths (or SQLite sidecars)."""
    if not target_paths:
        return [], 0
    watch_real = set()
    for p in target_paths:
        rp = os.path.realpath(str(p))
        watch_real.add(rp)
        watch_real.add(rp + "-wal")
        watch_real.add(rp + "-shm")
        watch_real.add(rp + "-journal")
    my_pid = os.getpid()
    found: List[Dict[str, Any]] = []
    unreadable_pids = 0
    seen = set()
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return [], 0
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == my_pid:
            continue
        fd_dir = entry / "fd"
        try:
            fds = list(fd_dir.iterdir())
        except PermissionError:
            unreadable_pids += 1
            continue
        except OSError:
            continue
        for fd in fds:
            try:
                raw_link = os.readlink(fd)
                clean_link = raw_link[:-10] if raw_link.endswith(" (deleted)") else raw_link
                target = os.path.realpath(clean_link)
            except OSError:
                continue
            if target in watch_real:
                key = (pid, target)
                if key in seen:
                    continue
                seen.add(key)
                comm = ""
                try:
                    comm = (entry / "comm").read_text(encoding="utf-8", errors="replace").strip()
                except OSError:
                    pass
                found.append({"pid": pid, "comm": comm, "path": target})
    return found, unreadable_pids


def atomic_copy_file(src_p: Path, dst_p: Path) -> None:
    dst_p.parent.mkdir(parents=True, exist_ok=True)
    existing_mode = None
    if dst_p.exists() and not dst_p.is_symlink():
        try:
            existing_mode = stat.S_IMODE(dst_p.stat().st_mode)
        except OSError:
            existing_mode = None
    fd, tmp_name = tempfile.mkstemp(prefix=".grail-merge.", suffix=".tmp", dir=str(dst_p.parent))
    tmp_p = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as dst_f, open(src_p, "rb") as src_f:
            shutil.copyfileobj(src_f, dst_f, length=1 << 20)
            dst_f.flush()
            os.fsync(dst_f.fileno())
        if existing_mode is not None:
            os.chmod(tmp_p, existing_mode)
        else:
            try:
                shutil.copystat(src_p, tmp_p)
            except OSError:
                pass
        os.replace(tmp_p, dst_p)
    except Exception:
        tmp_p.unlink(missing_ok=True)
        raise


def main() -> int:
    ap = argparse.ArgumentParser(description="Three-way merge-back of standby changes (dry-run by default)")
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--stage-dir", required=True, help="Path to standby-imports/<dataset>/<ts>")
    ap.add_argument("--manifest", default=DEFAULT_MANIFEST)
    ap.add_argument("--expected-generation", default=None, help="Optional pinned pre-takeover generation_id")
    ap.add_argument("--apply", action="store_true", help="Apply non-conflicting standby changes to live paths")
    ap.add_argument("--partial-apply", action="store_true", help="Allow --apply of non-conflicting files even if conflicts/unmapped exist")
    ap.add_argument("--allow-active-writers", action="store_true", help="Override active-writer guard on --apply (unsafe)")
    ap.add_argument("--allow-unverified-stage", action="store_true", help="Allow missing pull-back-summary.json (for local scratch tests only)")
    ap.add_argument("--backup-dir", default=None, help="Where to save overwritten/deleted live files when --apply is set")
    args = ap.parse_args()

    stage_dir = Path(args.stage_dir)
    cur_dir = stage_dir / "current"
    rec_path = stage_dir / ".grail-receipt.json"
    ptr_path = stage_dir / ".grail-current.json"
    summary_path = stage_dir / "pull-back-summary.json"

    if not cur_dir.is_dir():
        print(json.dumps({"ok": False, "error": f"stage current dir not found: {cur_dir}"}))
        return 2
    if not rec_path.is_file():
        print(json.dumps({"ok": False, "error": f"base receipt not found: {rec_path}"}))
        return 2
    if not ptr_path.is_file():
        print(json.dumps({"ok": False, "error": f"incomplete_staging_missing_pointer:{ptr_path}"}))
        return 2

    if summary_path.is_file():
        try:
            pb = json.loads(summary_path.read_text(encoding="utf-8"))
            if pb.get("ok") is not True or pb.get("incomplete"):
                print(json.dumps({"ok": False, "error": "incomplete_staging_summary", "summary": pb}))
                return 2
            if pb.get("dataset") != args.dataset:
                print(json.dumps({"ok": False, "error": f"staging_dataset_mismatch:summary={pb.get('dataset')},arg={args.dataset}"}))
                return 2
        except Exception as e:
            print(json.dumps({"ok": False, "error": f"unreadable_staging_summary:{e}"}))
            return 2
    elif not args.allow_unverified_stage:
        print(json.dumps({"ok": False, "error": f"incomplete_staging_missing_summary:{summary_path}"}))
        return 2

    mf = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    ds = next((d for d in mf.get("datasets", []) if d["dataset_id"] == args.dataset), None)
    if not ds:
        print(json.dumps({"ok": False, "error": f"dataset {args.dataset} not found in manifest"}))
        return 2

    entries = build_source_entries(ds)
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    ptr = json.loads(ptr_path.read_text(encoding="utf-8"))

    rec_ds = rec.get("dataset_id")
    ptr_ds = ptr.get("dataset_id")
    rec_gen = rec.get("generation_id")
    ptr_gen = ptr.get("generation_id")
    if not rec_ds or rec_ds != args.dataset:
        print(json.dumps({"ok": False, "error": f"receipt_dataset_mismatch:receipt={rec_ds},arg={args.dataset}"}))
        return 2
    if not ptr_ds or ptr_ds != args.dataset:
        print(json.dumps({"ok": False, "error": f"pointer_dataset_mismatch:ptr={ptr_ds},arg={args.dataset}"}))
        return 2
    if not rec_gen or not ptr_gen or ptr_gen != rec_gen:
        print(json.dumps({"ok": False, "error": f"incomplete_staging_ptr_rec_mismatch:ptr={ptr_gen},rec={rec_gen}"}))
        return 2
    if args.expected_generation and rec_gen != args.expected_generation:
        print(json.dumps({"ok": False, "error": f"generation_mismatch:expected={args.expected_generation},receipt={rec_gen}"}))
        return 2

    # BASE map: rel -> (sha256, is_sqlite) with strict path-traversal rejection
    base_map: Dict[str, Tuple[str, bool]] = {}
    known_db_rels = set()
    for f in rec.get("files", []):
        rel = (f.get("rel_path") or "").replace(os.sep, "/")
        if rel and not is_safe_rel(rel):
            print(json.dumps({"ok": False, "error": f"unsafe_receipt_rel_path:{rel}"}))
            return 2
        if rel and not f.get("sha256"):
            # Without a base hash the entry silently dropped out of the base map, so a
            # standby deletion of that file was never planned and merge-back reported ok.
            print(json.dumps({"ok": False, "error": f"receipt_entry_missing_sha256:{rel}"}))
            return 2
        if rel:
            base_map[rel] = (f["sha256"], False)
    for d in rec.get("sqlite_dbs", []):
        rel = (d.get("rel_path") or "").replace(os.sep, "/")
        if rel and not is_safe_rel(rel):
            print(json.dumps({"ok": False, "error": f"unsafe_receipt_db_rel_path:{rel}"}))
            return 2
        if rel and not d.get("sha256"):
            print(json.dumps({"ok": False, "error": f"receipt_db_entry_missing_sha256:{rel}"}))
            return 2
        if rel:
            base_map[rel] = (d["sha256"], True)
            known_db_rels.add(rel)
    for dr, _, is_db in entries:
        if is_db:
            known_db_rels.add(dr)

    # STANDBY map: rel -> Path (only skip -wal/-shm sidecars belonging to known SQLite DBs)
    standby_map: Dict[str, Path] = {}
    standby_symlinks: List[str] = []
    for root, dirs, files in os.walk(cur_dir):
        # A symlinked directory is not descended into by os.walk; treat it like a symlink entry.
        for dn in list(dirs):
            dp = Path(root) / dn
            if dp.is_symlink():
                standby_symlinks.append(os.path.relpath(dp, cur_dir).replace(os.sep, "/"))
        for fn in files:
            fp = Path(root) / fn
            if fp.is_symlink():
                standby_symlinks.append(os.path.relpath(fp, cur_dir).replace(os.sep, "/"))
                continue
            if not fp.is_file():
                continue
            rel = os.path.relpath(fp, cur_dir).replace(os.sep, "/")
            if not is_safe_rel(rel):
                print(json.dumps({"ok": False, "error": f"unsafe_standby_rel_path:{rel}"}))
                return 2
            if (rel.endswith("-wal") or rel.endswith("-shm")) and rel[:-4] in known_db_rels:
                continue
            if rel.endswith("-journal") and rel[:-8] in known_db_rels:
                continue
            standby_map[rel] = fp

    if base_map and not standby_map:
        print(json.dumps({"ok": False, "error": "incomplete_staging_empty_current_dir", "base_file_count": len(base_map)}))
        return 2

    # Symlinks are never replicated by migrate.py, but an agent running on the standby can
    # create one. Skipping them silently made a file replaced by a symlink look deleted on
    # the standby, so merge-back planned to delete the live file. Report them as conflicts.
    symlink_set = set(standby_symlinks)
    all_rels = sorted(set(base_map.keys()) | set(standby_map.keys()) | symlink_set)

    to_add: List[Dict[str, Any]] = []
    to_modify: List[Dict[str, Any]] = []
    to_delete: List[Dict[str, Any]] = []
    conflicts: List[Dict[str, Any]] = []
    unmapped: List[str] = []
    unchanged = 0
    converged = 0

    for rel in all_rels:
        live_p, is_db_entry, _ = map_rel_to_live(rel, entries)
        base_sha, is_db_base = base_map.get(rel, (None, False))
        is_db = is_db_entry or is_db_base
        sb_p = standby_map.get(rel)
        sb_sha = sha256_file(sb_p) if sb_p else None

        if live_p is None:
            if sb_sha is not None and sb_sha != base_sha:
                unmapped.append(rel)
            continue

        if live_p.is_symlink():
            conflicts.append({"rel": rel, "live_path": str(live_p), "is_sqlite": is_db, "reason": "live_path_is_symlink"})
            continue

        parts = rel.split("/")
        under_symlink = any("/".join(parts[:i]) in symlink_set for i in range(1, len(parts)))
        if rel in symlink_set or under_symlink:
            # Children of a directory replaced by a symlink were not inspected; keep the live files.
            conflicts.append({"rel": rel, "live_path": str(live_p) if live_p else None, "is_sqlite": is_db,
                              "reason": "standby_symlink_unsupported"})
            continue

        live_exists = live_p.exists() and live_p.is_file()
        live_sha = sha256_file(live_p) if live_exists else None

        live_wal = is_db and live_exists and has_nonempty_wal_or_journal(live_p)
        sb_wal = is_db and sb_p is not None and has_nonempty_wal_or_journal(sb_p)

        if sb_wal:
            conflicts.append({
                "rel": rel, "live_path": str(live_p), "is_sqlite": True,
                "reason": "sqlite_standby_uncheckpointed_wal",
                "base_present": base_sha is not None, "standby_present": True, "live_present": live_exists,
            })
            continue

        if sb_sha == base_sha:
            unchanged += 1
            continue

        if is_db and sb_p is not None and not sqlite_integrity_ok(sb_p):
            conflicts.append({
                "rel": rel, "live_path": str(live_p), "is_sqlite": True,
                "reason": "sqlite_standby_integrity_failed",
                "base_present": base_sha is not None, "standby_present": True, "live_present": live_exists,
            })
            continue

        if live_wal:
            conflicts.append({
                "rel": rel, "live_path": str(live_p), "is_sqlite": True,
                "reason": "sqlite_live_wal_present",
                "base_present": base_sha is not None, "standby_present": sb_sha is not None, "live_present": live_exists,
            })
            continue

        if sb_sha == live_sha:
            converged += 1
            continue

        if live_sha == base_sha:
            if sb_sha is not None and base_sha is None:
                to_add.append({"rel": rel, "live_path": str(live_p), "is_sqlite": is_db, "base_sha": None})
            elif sb_sha is not None and base_sha is not None:
                to_modify.append({"rel": rel, "live_path": str(live_p), "is_sqlite": is_db, "base_sha": base_sha})
            elif sb_sha is None and base_sha is not None:
                to_delete.append({"rel": rel, "live_path": str(live_p), "is_sqlite": is_db, "base_sha": base_sha})
            continue

        conflicts.append({
            "rel": rel, "live_path": str(live_p), "is_sqlite": is_db,
            "reason": "sqlite_both_modified" if is_db else "both_modified_or_diverged",
            "base_present": base_sha is not None, "standby_present": sb_sha is not None, "live_present": live_exists,
        })

    mutated_live_paths = [Path(x["live_path"]) for x in (to_add + to_modify + to_delete)]
    active_writers, unreadable_pids = detect_active_writers(mutated_live_paths)

    if args.apply and (conflicts or unmapped) and not args.partial_apply:
        print(json.dumps({
            "ok": False,
            "error": "conflicts_or_unmapped_present_refusing_apply",
            "dataset": args.dataset,
            "conflicts_count": len(conflicts),
            "conflicts": conflicts,
            "unmapped_count": len(unmapped),
            "unmapped_standby_files": unmapped,
            "hint": "Resolve conflicts first, or pass --partial-apply to apply only non-conflicting files.",
        }, ensure_ascii=False, indent=2))
        return 2

    if args.apply and active_writers and not args.allow_active_writers:
        print(json.dumps({
            "ok": False,
            "error": "active_writers_detected",
            "dataset": args.dataset,
            "active_writers": active_writers,
            "unreadable_other_uid_pids": unreadable_pids,
            "hint": "Stop writers/bots using these files before --apply (or pass --allow-active-writers to override).",
        }, ensure_ascii=False, indent=2))
        return 3

    applied = {"added": 0, "modified": 0, "deleted": 0, "skipped_toctou": 0}
    backup_dir: Optional[Path] = None
    if args.apply:
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        backup_dir = Path(args.backup_dir) if args.backup_dir else (stage_dir / f"live-backup-{ts}")
        for item in to_add:
            src_p = standby_map[item["rel"]]
            dst_p = Path(item["live_path"])
            if dst_p.exists():
                applied["skipped_toctou"] += 1
                conflicts.append({"rel": item["rel"], "live_path": str(dst_p), "is_sqlite": item["is_sqlite"], "reason": "toctou_live_created"})
                continue
            atomic_copy_file(src_p, dst_p)
            applied["added"] += 1
        for item in to_modify:
            src_p = standby_map[item["rel"]]
            dst_p = Path(item["live_path"])
            # TOCTOU re-check before mutating live file!
            cur_live_sha = sha256_file(dst_p) if dst_p.is_file() else None
            if cur_live_sha != item["base_sha"] or (item["is_sqlite"] and has_nonempty_wal_or_journal(dst_p)):
                applied["skipped_toctou"] += 1
                conflicts.append({"rel": item["rel"], "live_path": str(dst_p), "is_sqlite": item["is_sqlite"], "reason": "toctou_live_changed_before_apply"})
                continue
            bkp_p = backup_dir / item["rel"]
            if not ensure_contained(backup_dir, bkp_p):
                raise RuntimeError(f"backup path escape: {bkp_p}")
            bkp_p.parent.mkdir(parents=True, exist_ok=True)
            if dst_p.exists():
                shutil.copy2(dst_p, bkp_p)
            if item["is_sqlite"]:
                for suf in ("-wal", "-shm", "-journal"):
                    sp = Path(str(dst_p) + suf)
                    if sp.is_file():
                        shutil.copy2(sp, Path(str(bkp_p) + suf))
            atomic_copy_file(src_p, dst_p)
            if item["is_sqlite"]:
                for suf in ("-wal", "-shm", "-journal"):
                    Path(str(dst_p) + suf).unlink(missing_ok=True)
            applied["modified"] += 1
        for item in to_delete:
            dst_p = Path(item["live_path"])
            cur_live_sha = sha256_file(dst_p) if dst_p.is_file() else None
            if cur_live_sha != item["base_sha"] or (item["is_sqlite"] and has_nonempty_wal_or_journal(dst_p)):
                applied["skipped_toctou"] += 1
                conflicts.append({"rel": item["rel"], "live_path": str(dst_p), "is_sqlite": item["is_sqlite"], "reason": "toctou_live_changed_before_delete"})
                continue
            if dst_p.exists():
                bkp_p = backup_dir / item["rel"]
                if not ensure_contained(backup_dir, bkp_p):
                    raise RuntimeError(f"backup path escape: {bkp_p}")
                bkp_p.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(dst_p, bkp_p)
                dst_p.unlink()
                if item["is_sqlite"]:
                    for suf in ("-wal", "-shm", "-journal"):
                        Path(str(dst_p) + suf).unlink(missing_ok=True)
                applied["deleted"] += 1

    ok_result = len(conflicts) == 0 and len(unmapped) == 0 and applied["skipped_toctou"] == 0
    out = {
        "ok": ok_result,
        "mode": "apply" if args.apply else "dry_run",
        "dataset": args.dataset,
        "base_generation_id": rec_gen,
        "stage_dir": str(stage_dir),
        "unchanged": unchanged,
        "converged": converged,
        "non_conflicting": {
            "add": len(to_add),
            "modify": len(to_modify),
            "delete": len(to_delete),
            "items": {"add": to_add, "modify": to_modify, "delete": to_delete},
        },
        "conflicts_count": len(conflicts),
        "conflicts": conflicts,
        "unmapped_count": len(unmapped),
        "unmapped_standby_files": unmapped,
        "active_writers_count": len(active_writers),
        "active_writers": active_writers,
        "unreadable_other_uid_pids": unreadable_pids,
        "applied": applied if args.apply else None,
        "backup_dir": str(backup_dir) if backup_dir else None,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if ok_result else 2


if __name__ == "__main__":
    sys.exit(main())
