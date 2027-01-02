#!/usr/bin/env python3
"""
keelstate-migrate.py v3 — Incremental copy-only Tier-1 migration/sync, whole-file credential exclusion
(zero content alteration), atomic verified publish, flush barrier, rc=7 handling, and delta rollback.
Never moves, modifies, or deletes original source files.
"""

import time
import argparse
import datetime
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import keelstate_paths as _kp  # noqa: E402

DEFAULT_MANIFEST = _kp.default_manifest()
DEFAULT_TARGET_ROOT = os.environ.get("KEELSTATE_TARGET_ROOT") or "/mnt/keelstate"

# High-confidence credential patterns -> exclude WHOLE file (never silently alter source/translation content)
HIGH_CONF_SECRET_PATTERNS = [
    ("private_key", re.compile(r"-----BEGIN [A-Z0-9 ]{1,30}PRIVATE KEY-----[\r\n]+(?:(?:Proc-Type|DEK-Info):[^\r\n]+[\r\n]+)*[\r\n]*[A-Za-z0-9+/=\r\n]{8,}-----END [A-Z0-9 ]{1,30}PRIVATE KEY-----")),
    ("github_token", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b|\bgithub_pat_[A-Za-z0-9_]{30,}\b")),
    ("openai_anthropic_key", re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{24,}\b")),
    ("slack_token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{16,}\b")),
    ("aws_access_key", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("google_api_key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
    ("telegram_bot_token", re.compile(r"\b[0-9]{8,10}:[A-Za-z0-9_-]{35}\b")),
    ("jwt_token", re.compile(r"\beyJ[A-Za-z0-9_-]{15,}\.[A-Za-z0-9_-]{15,}\.[A-Za-z0-9_-]{15,}\b")),
]
GIT_EXTRA_SECRET_PATTERNS = [
    ("url_basic_auth", re.compile(r"https?://[^/\s:@{<$]+:[^/\s:@{<$]{6,}@")),
    ("bearer_token", re.compile(r"(?i)authorization:\s*bearer\s+[A-Za-z0-9._\-]{20,}")),
    ("grail_bundle_assignment", re.compile(r"GRAIL_(?:BUNDLE|MASTER_KEY)\s*=\s*['\"]?[A-Za-z0-9:+/=_-]{20,}")),
    ("aws_secret_assignment", re.compile(r"(?i)aws_secret_access_key\s*[=:]\s*['\"]?[A-Za-z0-9/+]{32,}")),
]

HIGH_CONF_TRIGGERS = ("PRIVATE KEY", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "sk-", "xox", "AKIA", "ASIA", "AIza", "eyJ")

CREDENTIAL_FILENAMES = {
    ".env", ".env.local", ".env.production", "auth.json", "credentials.json",
    "box-secrets.json", "host-secrets.json", "cookies.sqlite", "cookies.txt",
    "id_rsa", "id_ed25519", "id_ecdsa", ".netrc", ".npmrc", ".pypirc",
    ".curlauth", ".htpasswd",
}
CREDENTIAL_EXTS = {".pem", ".key", ".p12", ".pfx", ".jks", ".kdbx"}
SCAN_TEXT_EXTS = {
    ".txt", ".md", ".json", ".jsonl", ".yaml", ".yml", ".toml", ".ini", ".cfg", ".conf",
    ".env", ".sh", ".bash", ".py", ".js", ".ts", ".mjs", ".cjs", ".rsc", ".xml", ".html", ".sql", ".ps1",
}


def parse_mountinfo() -> list[tuple[str, str, str]]:
    mounts = []
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as f:
            for line in f:
                parts = line.strip().split(" - ")
                if len(parts) != 2:
                    continue
                left, right = parts[0].split(), parts[1].split()
                if len(left) >= 5 and len(right) >= 1:
                    mounts.append((left[0], left[4].replace("\\040", " "), right[0]))
    except OSError:
        pass
    return mounts


def check_mountpoint_shadow_guard(mnt_dir: Path, allow_local_dir: bool) -> tuple[bool, str]:
    if mnt_dir.is_symlink() and not mnt_dir.exists():
        return False, f"shadow_guard_blocked:dangling_rootless_symlink:{mnt_dir}"
    if allow_local_dir:
        return True, "local_dir_explicitly_allowed"
    resolved = str(mnt_dir.resolve()) if mnt_dir.exists() else str(mnt_dir)
    best_id = best_mnt = best_fs = ""
    for mid, mnt, fstype in parse_mountinfo():
        if resolved == mnt or resolved.startswith(mnt.rstrip("/") + "/"):
            if len(mnt) > len(best_mnt):
                best_id, best_mnt, best_fs = mid, mnt, fstype
    if best_fs.startswith("fuse") or "zerofs" in best_fs.lower():
        return True, f"verified_fuse_mount:id={best_id}:{best_mnt}({best_fs})"
    if best_fs == "zfs" and resolved == best_mnt:
        return True, f"verified_zfs_mount:id={best_id}:{best_mnt}({best_fs})"
    return False, f"shadow_guard_blocked:target={resolved} resolves to fstype={best_fs or 'unknown'} at {best_mnt or '/'}; expected fuse/zerofs or direct zfs mount"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_json(path: Path, data: dict, compact: bool = False, do_fsync: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")) if compact else json.dumps(data, ensure_ascii=False, indent=2)
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload + "\n")
        f.flush()
        if do_fsync:
            os.fsync(f.fileno())
    os.replace(tmp, path)


def check_clear_credential_file(path: Path) -> str | None:
    """Return exclusion reason if file is clearly a credential; None if safe to copy intact."""
    name = path.name.lower()
    if name in CREDENTIAL_FILENAMES or path.suffix.lower() in CREDENTIAL_EXTS:
        return "credential_filename"
    if name.startswith(("id_rsa", "id_ed25519", "id_ecdsa", "id_dsa")) and not name.endswith(".pub"):
        return "credential_filename"
    code_exts = {".cs", ".py", ".js", ".ts", ".go", ".rs", ".java", ".c", ".h", ".cpp", ".rb", ".php", ".md", ".sh"}
    if path.suffix.lower() not in code_exts and not name.endswith(".example") and re.search(r"(^|[^a-z])(secrets?|credentials?|cookies?|passwd)([^a-z]|$)", name):
        return "credential_filename"
    if path.suffix.lower() not in code_exts and name in {"token", "tokens", "token.json", "tokens.json"}:
        return "credential_filename"
    # Scan any text-like file (any extension, including none) in overlapping windows,
    # so tokens past column 4096 or in extensionless scripts are not missed.
    try:
        size = path.stat().st_size
        if size > 20 * 1024 * 1024:
            return None
        raw = path.read_bytes()
    except OSError:
        return None
    if b"\x00" in raw[:8192] and path.suffix.lower() not in SCAN_TEXT_EXTS:
        return None
    txt = raw.decode("utf-8", errors="ignore")
    if "PRIVATE KEY-----" in txt and HIGH_CONF_SECRET_PATTERNS[0][1].search(txt):
        return "high_confidence_private_key"
    step = 2048
    for i in range(0, max(1, len(txt)), step):
        chunk = txt[i:i + step + 512]
        if not any(t in chunk for t in HIGH_CONF_TRIGGERS) and ":" not in chunk and "=" not in chunk:
            continue
        for cat, pat in HIGH_CONF_SECRET_PATTERNS:
            if pat.search(chunk):
                return f"high_confidence_{cat}"
        for cat, pat in GIT_EXTRA_SECRET_PATTERNS:
            if pat.search(chunk):
                return f"high_confidence_{cat}"
    return None


_GIT_SCAN_CACHE: dict[str, tuple[bool, list[str]]] = {}


def scan_git_repo(git_dir: Path) -> tuple[bool, list[str]]:
    """Scan a repo's full history (all refs), config and hooks for high-confidence secrets.
    Returns (clean, finding_types). Never returns or prints secret values."""
    key = str(git_dir)
    if key in _GIT_SCAN_CACHE:
        return _GIT_SCAN_CACHE[key]
    findings: set[str] = set()
    texts: list[str] = []
    try:
        r = subprocess.run(
            ["git", "-C", str(git_dir.parent), "log", "--all", "-p", "--no-color", "--no-ext-diff"],
            capture_output=True, timeout=600,
        )
        texts.append(r.stdout.decode("utf-8", errors="ignore"))
        if r.returncode != 0:
            findings.add("git_log_failed")
    except Exception:
        findings.add("git_log_failed")
    try:
        all_obj = subprocess.run(
            ["git", "-C", str(git_dir.parent), "cat-file", "--batch-all-objects", "--batch"],
            capture_output=True, timeout=600,
        )
        texts.append(all_obj.stdout.decode("utf-8", errors="ignore"))
        if all_obj.returncode != 0:
            findings.add("git_objects_scan_failed")
    except Exception:
        findings.add("git_objects_scan_failed")
    for rel in ("config",):
        p = git_dir / rel
        if p.exists():
            try:
                texts.append(p.read_text(encoding="utf-8", errors="ignore"))
            except OSError:
                pass
    hooks = git_dir / "hooks"
    if hooks.is_dir():
        for h in hooks.iterdir():
            if h.is_file() and not h.name.endswith(".sample"):
                try:
                    texts.append(h.read_text(encoding="utf-8", errors="ignore"))
                except OSError:
                    pass
    for txt in texts:
        for cat, pat in HIGH_CONF_SECRET_PATTERNS:
            if pat.search(txt):
                findings.add(cat)
        for m in GIT_EXTRA_SECRET_PATTERNS:
            if m[1].search(txt):
                findings.add(m[0])
    res = (len(findings) == 0, sorted(findings))
    _GIT_SCAN_CACHE[key] = res
    return res


def git_path_allowed(fp: Path) -> tuple[bool, str | None]:
    """For paths inside a .git dir: allowed only if that repo scans clean."""
    parts = fp.parts
    if ".git" not in parts:
        return True, None
    idx = len(parts) - 1 - list(reversed(parts)).index(".git")
    git_dir = Path(*parts[: idx + 1])
    clean, kinds = scan_git_repo(git_dir)
    return clean, None if clean else "git_repo_secret_findings:" + ",".join(kinds)


def sqlite_src_sig(src_db: Path) -> list:
    sig = []
    for suf in ("", "-wal"):
        p = Path(str(src_db) + suf)
        if p.exists():
            st = p.stat()
            sig.append([suf, st.st_size, st.st_mtime_ns])
        else:
            sig.append([suf, -1, -1])
    return sig


def _sqlite_is_db(path: Path) -> bool:
    try:
        with open(path, "rb") as f:
            return f.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


def sqlite_online_backup(src_db: Path, dst_db: Path) -> dict:
    """Consistent online backup. Never uses immutable=1 while a non-empty WAL exists
    (immutable ignores WAL and would silently drop committed transactions)."""
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = dst_db.with_suffix(".db.tmp")
    for extra in ("", "-wal", "-shm", "-journal"):
        p = Path(str(tmp_db) + extra)
        if p.exists():
            p.unlink()
    wal = Path(str(src_db) + "-wal")
    wal_bytes = wal.stat().st_size if wal.exists() else 0
    method_used = "ro_online_backup"
    last_err = ""
    for attempt in range(1, 4):
        src_conn = dst_conn = None
        try:
            src_conn = sqlite3.connect(Path(os.path.abspath(str(src_db))).as_uri() + "?mode=ro", uri=True, timeout=10.0)
            dst_conn = sqlite3.connect(str(tmp_db))
            src_conn.backup(dst_conn)
            try:
                dst_conn.execute("PRAGMA journal_mode=DELETE")
            except sqlite3.Error:
                pass
            res = dst_conn.execute("PRAGMA integrity_check").fetchall()
            integrity = res[0][0] if res else "unknown"
            dst_conn.commit()
            # Close BEFORE rename/hash so no WAL checkpoint happens after hashing.
            dst_conn.close(); dst_conn = None
            src_conn.close(); src_conn = None
            if integrity != "ok":
                tmp_db.unlink(missing_ok=True)
                return {"ok": False, "integrity_check": integrity, "method": method_used}
            os.replace(tmp_db, dst_db)
            for extra in ("-wal", "-shm", "-journal"):
                p = Path(str(dst_db) + extra)
                if p.exists():
                    p.unlink()
            return {
                "ok": True,
                "integrity_check": "ok",
                "method": method_used,
                "size_bytes": dst_db.stat().st_size,
                "sha256": sha256_file(dst_db),
            }
        except sqlite3.Error as e:
            last_err = type(e).__name__
            if dst_conn: dst_conn.close()
            if src_conn: src_conn.close()
            for extra in ("", "-wal", "-shm", "-journal"):
                p = Path(str(tmp_db) + extra)
                if p.exists():
                    p.unlink()
            time.sleep(1.0 * attempt)
    if wal_bytes > 0:
        # Fail this DB export instead of copying a WAL-less stale image.
        return {"ok": False, "integrity_check": f"backup_failed_with_wal:{last_err}", "method": "none"}
    # No WAL data: immutable read is safe (nothing uncheckpointed to lose).
    src_conn = dst_conn = None
    try:
        method_used = "ro_immutable_backup_no_wal"
        src_conn = sqlite3.connect(Path(os.path.abspath(str(src_db))).as_uri() + "?mode=ro&immutable=1", uri=True, timeout=10.0)
        dst_conn = sqlite3.connect(str(tmp_db))
        src_conn.backup(dst_conn)
        res = dst_conn.execute("PRAGMA integrity_check").fetchall()
        integrity = res[0][0] if res else "unknown"
        dst_conn.close(); dst_conn = None
        src_conn.close(); src_conn = None
        if integrity != "ok":
            tmp_db.unlink(missing_ok=True)
            return {"ok": False, "integrity_check": integrity, "method": method_used}
        os.replace(tmp_db, dst_db)
        return {
            "ok": True,
            "integrity_check": "ok",
            "method": method_used,
            "size_bytes": dst_db.stat().st_size,
            "sha256": sha256_file(dst_db),
        }
    except sqlite3.Error as e:
        return {"ok": False, "integrity_check": f"backup_failed:{type(e).__name__}", "method": method_used}
    finally:
        if dst_conn: dst_conn.close()
        if src_conn: src_conn.close()


def collect_dataset_files(ds: dict, filter_rules: dict) -> tuple[list[tuple[Path, str]], int]:
    excl_dirs = set(filter_rules.get("excluded_dirs", []))
    excl_exts = set(filter_rules.get("excluded_exts", []))
    excl_names = set(filter_rules.get("excluded_names", []))
    max_file = int(filter_rules.get("max_single_file_bytes", 15 * 1024 * 1024))
    items = []
    skipped = 0
    missing_sources = ds.setdefault("_missing_sources", [])

    for src in ds.get("sources", []):
        src_path = Path(src["path"])
        dest_rel = src["dest_rel"]
        is_agent = src.get("filter_profile") == "agent_data"
        if not src_path.exists():
            # Missing source root must not be treated as "everything deleted".
            missing_sources.append(str(src_path))
            continue
        if src_path.is_symlink():
            skipped += 1
            ds.setdefault("_symlink_rels", set()).add(dest_rel.strip("/"))
        elif src_path.is_file():
            sz = src_path.lstat().st_size
            if not is_agent and (src_path.name.lower() in excl_names or src_path.suffix.lower() in excl_exts or sz > max_file):
                skipped += 1
            else:
                items.append((src_path, dest_rel))
        elif src_path.is_dir():
            for root, dirs, files in os.walk(src_path, followlinks=False):
                if not is_agent:
                    dirs[:] = [d for d in dirs if d not in excl_dirs and not d.startswith((".venv", "venv"))]
                for dn in dirs:
                    dp = Path(root) / dn
                    if dp.is_symlink():
                        # os.walk does not descend into symlinked directories.
                        ds.setdefault("_symlink_rels", set()).add(
                            os.path.join(dest_rel, os.path.relpath(dp, src_path)).replace(os.sep, "/"))
                for fn in files:
                    fp = Path(root) / fn
                    if fp.is_symlink() or not fp.is_file():
                        skipped += 1
                        if fp.is_symlink():
                            # Remember skipped symlinks: a regular file replaced by a symlink
                            # must not be treated as deleted from the source (see export).
                            ds.setdefault("_symlink_rels", set()).add(
                                os.path.join(dest_rel, os.path.relpath(fp, src_path)).replace(os.sep, "/"))
                        continue
                    try:
                        sz = fp.lstat().st_size
                    except OSError:
                        skipped += 1
                        continue
                    if not is_agent:
                        ext = fp.suffix.lower()
                        if fn.lower() in excl_names or ext in excl_exts or fn.endswith((".db-wal", ".db-shm", ".sqlite-wal", ".sqlite-shm", ".sqlite3-wal", ".sqlite3-shm", "-wal", "-shm", ".lock")) or sz > max_file:
                            skipped += 1
                            continue
                    sub_rel = os.path.relpath(fp, src_path)
                    items.append((fp, os.path.join(dest_rel, sub_rel)))
    return items, skipped


def select_datasets(manifest: dict, dataset_filter: list[str] | None) -> list[dict]:
    all_ds = manifest.get("datasets", [])
    if not dataset_filter:
        return all_ds
    wanted = set(dataset_filter)
    selected = [d for d in all_ds if d["dataset_id"] in wanted or d.get("bot_id") in wanted]
    if not selected:
        raise SystemExit(json.dumps({"ok": False, "error": f"No matching datasets for {sorted(wanted)}"}))
    return selected


def run_hook(cmd_template: str | None, ds_id: str) -> tuple[int, str]:
    if not cmd_template:
        return 0, "no_hook"
    r = subprocess.run(cmd_template.replace("{dataset}", ds_id), shell=True, capture_output=True, text=True)
    return r.returncode, (r.stdout.strip() or r.stderr.strip())[:300]


def dataset_data_root(target_root: Path, ds_id: str) -> tuple[Path, Path]:
    mnt_dir = target_root / ds_id
    ds_dir = mnt_dir if mnt_dir.is_symlink() else (mnt_dir / "data")
    return mnt_dir, ds_dir


def cmd_dry_run(manifest: dict, datasets: list[dict], target_root: Path, allow_local_dir: bool) -> int:
    filter_rules = manifest.get("filter_rules", {})
    total_files = total_bytes = shadow_failures = 0
    for ds in datasets:
        mnt_dir, _ = dataset_data_root(target_root, ds["dataset_id"])
        ok_guard, _ = check_mountpoint_shadow_guard(mnt_dir, allow_local_dir)
        if not ok_guard:
            shadow_failures += 1
        files, _ = collect_dataset_files(ds, filter_rules)
        total_files += len(files) + len(ds.get("sqlite_dbs", []))
        total_bytes += sum(p.stat().st_size for p, _ in files)
        for db in ds.get("sqlite_dbs", []):
            p = Path(db["source"])
            if p.exists():
                total_bytes += p.stat().st_size
    print(json.dumps({
        "ok": shadow_failures == 0,
        "command": "dry-run",
        "datasets_checked": len(datasets),
        "shadow_guard_failures": shadow_failures,
        "total_files": total_files,
        "total_bytes": total_bytes,
    }, ensure_ascii=False, indent=2))
    return 0 if shadow_failures == 0 else 2


def _recover_interrupted_export(ds_dir: Path, current_dir: Path, rollback_dir: Path, jdir: Path) -> None:
    """Undo a partially applied export using its delta rollback."""
    delta_path = jdir / "delta.json"
    if not delta_path.exists():
        delta_path = rollback_dir / "delta.json"
    if delta_path.exists():
        try:
            delta = json.loads(delta_path.read_text(encoding="utf-8"))
        except Exception:
            delta = {}
        for rel in delta.get("added_files", []):
            (current_dir / rel).unlink(missing_ok=True)
        for rel in delta.get("saved_files", []):
            src_rb = rollback_dir / "files" / rel
            if src_rb.exists():
                dst = current_dir / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src_rb, dst)
    prev_rcp = rollback_dir / "prev-receipt.json"
    receipt_path = ds_dir / ".grail-receipt.json"
    if prev_rcp.exists():
        shutil.copy2(prev_rcp, receipt_path)


def _flush_pending_path(ds_id: str) -> Path:
    """Host-local marker: a published generation whose flush barrier has not succeeded yet."""
    base = Path(os.environ["GRAIL_FLUSH_PENDING_DIR"]) if os.environ.get("GRAIL_FLUSH_PENDING_DIR") else (_STATE_BASE / "flush-pending")
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in ds_id)
    return base / safe


def _state_base_for_manifest(manifest_path: str | None) -> Path:
    """Journal and flush markers live next to the manifest, not in a global live state dir."""
    if manifest_path:
        return Path(manifest_path).resolve().parent / "state"
    return Path(DEFAULT_MANIFEST).resolve().parent / "state"


def cmd_export(
    manifest: dict,
    datasets: list[dict],
    target_root: Path,
    allow_local_dir: bool,
    promote_cmd: str | None,
    flush_cmd: str | None,
    manifest_path: str | None = None,
    full_hash_check: bool = False,
    scrub_hash_max: int = 0,
    scrub_offset: int | None = None,
) -> int:
    """
    Incremental copy-only sync into current/ (does NOT accumulate full generations!).
    - Whole-file exclusion for clear credentials (logged as paths-only in .grail-excluded-paths.json).
    - Zero in-place content mutation.
    - Delta rollback saved in .grail-rollback/ (only modified/deleted files).
    - Atomic .grail-current.json publish ONLY after verify + mount_id TOCTOU + flush barrier.
    - rc=7 admission control defers cleanly with NO partial publish.
    """
    global _STATE_BASE
    _STATE_BASE = _state_base_for_manifest(manifest_path)
    filter_rules = manifest.get("filter_rules", {})
    gen_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
    published = []
    deferred_rc7 = []
    tot_copied = tot_unchanged = tot_deleted = tot_excluded_creds = tot_bytes = sqlite_ok_count = 0
    tot_scrubbed_ok = tot_scrub_repaired = 0

    for ds in datasets:
        ds_id = ds["dataset_id"]
        mnt_dir, ds_dir = dataset_data_root(target_root, ds_id)

        if promote_cmd:
            prc, pout = run_hook(promote_cmd, ds_id)
            if prc == 7:
                deferred_rc7.append({"dataset_id": ds_id, "reason": "admission_control_rc7", "detail": pout})
                continue
            if prc != 0:
                print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": f"promote_failed_rc={prc}:{pout}"}))
                return prc

        ok_guard, guard_msg = check_mountpoint_shadow_guard(mnt_dir, allow_local_dir)
        if not ok_guard:
            print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": guard_msg}))
            return 2

        current_dir = ds_dir / "current"
        rollback_dir = ds_dir / ".grail-rollback"
        receipt_path = ds_dir / ".grail-receipt.json"
        ptr_path = ds_dir / ".grail-current.json"
        excl_log_path = ds_dir / ".grail-excluded-paths.json"
        current_dir.mkdir(parents=True, exist_ok=True)

        # Load previous receipt for incremental diffing
        prev_receipt = json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.exists() else None
        prev_files_map = {f["rel_path"]: f for f in (prev_receipt.get("files", []) if prev_receipt else [])}
        prev_gen = prev_receipt.get("generation_id") if prev_receipt else None

        # Crash recovery: if a previous export died mid-way, restore current/ from its
        # delta rollback before starting a new export (prevents torn published state).
        # Journal lives on local disk (not on FUSE) so crash recovery costs no R2 writes.
        journal_root = Path(os.environ["GRAIL_EXPORT_JOURNAL_DIR"]) if os.environ.get("GRAIL_EXPORT_JOURNAL_DIR") else (_STATE_BASE / "export-journal")
        jdir = journal_root / ds_id
        inprog_path = jdir / "in-progress.json"
        jdelta_path = jdir / "delta.json"
        inprog_recovered = False
        pending_marker = _flush_pending_path(ds_id)
        pending_published_ok = False
        if pending_marker.exists():
            try:
                pgen = pending_marker.read_text(encoding="utf-8").strip()
                p_j = json.loads(ptr_path.read_text(encoding="utf-8")) if ptr_path.exists() else {}
                r_j = json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.exists() else {}
                pending_published_ok = bool(pgen and p_j.get("generation_id") == pgen and r_j.get("generation_id") == pgen)
            except Exception:
                pending_published_ok = False
            if not pending_published_ok:
                # Crash happened after writing pending_flush but before pointer+receipt matched -> treat as interrupted export!
                pending_marker.unlink(missing_ok=True)
        if inprog_path.exists() and pending_marker.exists() and pending_published_ok:
            # Published generation; only the flush is outstanding. Do not roll it back.
            inprog_path.unlink(missing_ok=True)
        elif inprog_path.exists():
            _recover_interrupted_export(ds_dir, current_dir, rollback_dir, jdir)
            inprog_recovered = True
            # Reload receipt after recovery so incremental skip sees the restored generation.
            prev_receipt = json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.exists() else None
            prev_files_map = {f["rel_path"]: f for f in (prev_receipt.get("files", []) if prev_receipt else [])}
            prev_gen = prev_receipt.get("generation_id") if prev_receipt else None
        jdir.mkdir(parents=True, exist_ok=True)
        jdelta_path.unlink(missing_ok=True)
        inprog_path.write_text(json.dumps({"started_at": time.time(), "pid": os.getpid()}) + "\n", encoding="utf-8")

        # Rollback dir is reset lazily on the first actual change, so a no-op export
        # keeps the previous delta rollback.
        rollback_reset = {"done": rollback_dir.exists() and inprog_recovered}

        def _reset_rollback() -> None:
            if rollback_reset["done"]:
                return
            if rollback_dir.exists():
                shutil.rmtree(rollback_dir)
            rollback_dir.mkdir(parents=True, exist_ok=True)
            if prev_receipt:
                dst_prev = rollback_dir / "prev-receipt.json"
                if receipt_path.exists():
                    shutil.copyfile(receipt_path, dst_prev)
                else:
                    atomic_write_json(dst_prev, prev_receipt, compact=True, do_fsync=not bool(flush_cmd))
            rollback_reset["done"] = True

        rollback_added: list[str] = []
        rollback_saved: list[str] = []
        def _journal_delta() -> None:
            # Local-disk journal, written before each mutation (no R2 cost).
            atomic_write_json(jdelta_path, {
                "generation_id": gen_id,
                "previous_generation": prev_gen,
                "added_files": rollback_added,
                "saved_files": rollback_saved,
            })

        ds.pop("_missing_sources", None)
        files, skipped_rules = collect_dataset_files(ds, filter_rules)
        if ds.get("_missing_sources"):
            inprog_path.unlink(missing_ok=True)
            print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id,
                              "error": "source_root_missing", "missing_sources": ds.pop("_missing_sources")}))
            return 6

        # Auto-discover SQLite DBs inside working dirs and back them up consistently
        # (raw copy drops -wal). They are removed from the raw file list.
        known_db_src = {db["source"] for db in ds.get("sqlite_dbs", [])}
        known_db_dst = {db["dest_rel"] for db in ds.get("sqlite_dbs", [])}
        auto_dbs: list[dict] = []
        excluded_creds_pre: list[dict] = []
        kept_files = []
        for src_p, dest_rel in files:
            if dest_rel not in known_db_dst and str(src_p) not in known_db_src and _sqlite_is_db(src_p):
                cred_reason = check_clear_credential_file(src_p)
                if cred_reason:
                    excluded_creds_pre.append({"source_path": str(src_p), "rel_path": dest_rel, "reason": cred_reason})
                    continue
                auto_dbs.append({"source": str(src_p), "dest_rel": dest_rel, "auto_discovered": True})
                continue
            if dest_rel in known_db_dst:
                continue
            kept_files.append((src_p, dest_rel))
        files = kept_files
        sqlite_list = list(ds.get("sqlite_dbs", [])) + auto_dbs
        excluded_creds: list[dict] = list(excluded_creds_pre)
        tot_excluded_creds += len(excluded_creds_pre)
        new_receipt_files: list[dict] = []
        desired_rels: set[str] = set()
        ds_copied = 0
        ds_deleted = 0
        ds_dbs_updated = 0
        ds_dbs_skipped = 0
        prev_dbs_map = {d["rel_path"]: d for d in (prev_receipt or {}).get("sqlite_dbs", [])}

        for file_idx, (src_p, dest_rel) in enumerate(files):
            git_ok, git_reason = git_path_allowed(src_p)
            if not git_ok:
                excluded_creds.append({"source_path": str(src_p), "rel_path": dest_rel, "reason": git_reason})
                tot_excluded_creds += 1
                continue
            cred_reason = check_clear_credential_file(src_p)
            if cred_reason:
                excluded_creds.append({"source_path": str(src_p), "rel_path": dest_rel, "reason": cred_reason})
                tot_excluded_creds += 1
                continue

            desired_rels.add(dest_rel)
            st = src_p.stat()
            dst_p = current_dir / dest_rel
            prev = prev_files_map.get(dest_rel)

            # Incremental skip when size & mtime_ns match and target exists with matching size (avoid reading 53k unchanged files over FUSE)
            # Periodic cheap hash scrub (--scrub-hash-max N) or full repair (--full-hash-check) re-hashes selected files to catch same-size corruption or mtime-preserving edits.
            if prev and dst_p.exists() and prev.get("size_bytes") == st.st_size and prev.get("src_mtime_ns") == st.st_mtime_ns and dst_p.stat().st_size == st.st_size:
                do_scrub = full_hash_check
                if not do_scrub and scrub_hash_max > 0 and len(files) > 0:
                    stride = max(1, (len(files) + scrub_hash_max - 1) // scrub_hash_max)
                    bucket = (int(time.time() // 86400) if scrub_offset is None else int(scrub_offset)) % stride
                    do_scrub = (file_idx % stride) == bucket
                if not do_scrub:
                    new_receipt_files.append(prev)
                    tot_unchanged += 1
                    tot_bytes += st.st_size
                    continue
                src_sha = sha256_file(src_p)
                dst_sha = sha256_file(dst_p)
                if src_sha == prev.get("sha256") and dst_sha == src_sha:
                    new_receipt_files.append(prev)
                    tot_unchanged += 1
                    tot_scrubbed_ok += 1
                    tot_bytes += st.st_size
                    continue
                # Hash mismatch detected by scrub/full-hash-check -> fall through to repair copy!
                tot_scrub_repaired += 1

            # Save overwritten file to delta rollback
            _reset_rollback()
            if dst_p.exists():
                rb_p = rollback_dir / "files" / dest_rel
                rb_p.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(dst_p, rb_p)
                rollback_saved.append(dest_rel)
            else:
                rollback_added.append(dest_rel)
            _journal_delta()

            dst_p.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_p, dst_p)
            new_receipt_files.append({
                "rel_path": dest_rel,
                "source_path": str(src_p),
                "size_bytes": st.st_size,
                "src_mtime_ns": st.st_mtime_ns,
                "sha256": sha256_file(dst_p),
            })
            tot_copied += 1
            ds_copied += 1
            tot_bytes += st.st_size

        # Remove files deleted from source (saving them into delta rollback)
        symlink_rels = {r.replace(os.sep, "/") for r in ds.pop("_symlink_rels", set())}
        for old_rel in set(prev_files_map.keys()) - desired_rels:
            old_norm = old_rel.replace(os.sep, "/")
            parts = old_norm.split("/")
            if old_norm in symlink_rels or any("/".join(parts[:i]) in symlink_rels for i in range(1, len(parts))):
                # Source entry still exists but is now a symlink, which is never replicated.
                # Keep the last replicated regular-file copy instead of deleting it.
                new_receipt_files.append(prev_files_map[old_rel])
                continue
            old_p = current_dir / old_rel
            if old_p.exists():
                _reset_rollback()
                rb_p = rollback_dir / "files" / old_rel
                rb_p.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(old_p, rb_p)
                rollback_saved.append(old_rel)
                _journal_delta()
                old_p.unlink()
                tot_deleted += 1
                ds_deleted += 1

        # SQLite online backups (skip when db + -wal + -shm mtime/size are unchanged)
        new_receipt_dbs = []
        for db in sqlite_list:
            src_db = Path(db["source"])
            if not src_db.exists():
                continue
            dst_db = current_dir / db["dest_rel"]
            cur_sig = sqlite_src_sig(src_db)
            prev_db = prev_dbs_map.get(db["dest_rel"])
            if prev_db and dst_db.exists() and prev_db.get("src_sig") == cur_sig:
                db_hash_ok = True
                if (full_hash_check or scrub_hash_max > 0) and prev_db.get("sha256"):
                    if sha256_file(dst_db) != prev_db.get("sha256"):
                        db_hash_ok = False
                        tot_scrub_repaired += 1
                    else:
                        tot_scrubbed_ok += 1
                if db_hash_ok:
                    new_receipt_dbs.append(prev_db)
                    sqlite_ok_count += 1
                    ds_dbs_skipped += 1
                    tot_bytes += prev_db.get("size_bytes", 0)
                    continue
            _reset_rollback()
            if dst_db.exists():
                rb_db = rollback_dir / "files" / db["dest_rel"]
                rb_db.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(dst_db, rb_db)
                rollback_saved.append(db["dest_rel"])
            else:
                rollback_added.append(db["dest_rel"])
            _journal_delta()
            info = sqlite_online_backup(src_db, dst_db)
            if not info["ok"]:
                print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": f"sqlite_integrity_failed:{src_db}"}))
                return 6
            sqlite_ok_count += 1
            ds_dbs_updated += 1
            tot_bytes += info["size_bytes"]
            new_receipt_dbs.append({"rel_path": db["dest_rel"], "source_path": str(src_db), "src_sig": cur_sig, **info})

        # Post-copy TOCTOU mount_id check
        ok_post, post_msg = check_mountpoint_shadow_guard(mnt_dir, allow_local_dir)
        if not ok_post or post_msg != guard_msg:
            print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": f"mount_identity_changed_toctou:before={guard_msg},after={post_msg}"}))
            return 6

        # True zero-write no-op: if nothing changed and pointer+receipt already exist, skip metadata writes & flush (0 R2 ops)
        pending_flush = _flush_pending_path(ds_id)
        ptr_gen_cur = None
        if ptr_path.exists():
            try:
                ptr_gen_cur = json.loads(ptr_path.read_text(encoding="utf-8")).get("generation_id")
            except Exception:
                ptr_gen_cur = None
        unchanged = (
            ds_copied == 0 and ds_deleted == 0 and ds_dbs_updated == 0
            and ptr_path.exists() and receipt_path.exists()
            and bool(ptr_gen_cur) and ptr_gen_cur == prev_gen
        )
        if unchanged and not pending_flush.exists():
            inprog_path.unlink(missing_ok=True)
            published.append(ds_id)
            continue
        if unchanged and pending_flush.exists():
            # Previous export published but its flush barrier failed: retry only the flush.
            frc, fout = run_hook(flush_cmd, ds_id) if flush_cmd else (0, "sync")
            if not flush_cmd:
                os.sync()
            if frc != 0:
                inprog_path.unlink(missing_ok=True)
                print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": f"flush_barrier_failed_rc={frc}:{fout}"}))
                return 5
            pending_flush.unlink(missing_ok=True)
            inprog_path.unlink(missing_ok=True)
            published.append(ds_id)
            continue

        # Save delta rollback metadata (prev-receipt.json already saved once in _reset_rollback)
        do_meta_fsync = not bool(flush_cmd)
        if prev_receipt and not (rollback_dir / "prev-receipt.json").exists():
            atomic_write_json(rollback_dir / "prev-receipt.json", prev_receipt, compact=True, do_fsync=do_meta_fsync)
        atomic_write_json(rollback_dir / "delta.json", {
            "generation_id": gen_id,
            "previous_generation": prev_gen,
            "added_files": rollback_added,
            "saved_files": rollback_saved,
        }, compact=True, do_fsync=do_meta_fsync)

        # Write paths-only excluded credentials log ONLY when changed (NEVER values)
        prev_excl_paths = None
        if excl_log_path.exists():
            try:
                prev_excl_paths = json.loads(excl_log_path.read_text(encoding="utf-8")).get("excluded_paths")
            except Exception:
                prev_excl_paths = None
        if prev_excl_paths != excluded_creds:
            atomic_write_json(excl_log_path, {
                "dataset_id": ds_id,
                "generation_id": gen_id,
                "excluded_credential_count": len(excluded_creds),
                "excluded_paths": excluded_creds,
            }, compact=True, do_fsync=do_meta_fsync)

        new_receipt = {
            "schema_version": "grail.export.receipt.v3",
            "dataset_id": ds_id,
            "bot_id": ds.get("bot_id"),
            "bot_name": ds.get("bot_name"),
            "generation_id": gen_id,
            "previous_generation": prev_gen,
            "exported_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "shadow_guard": guard_msg,
            "copy_only": True,
            "incremental": True,
            "content_altered": False,
            "skipped_by_rules": skipped_rules,
            "excluded_credential_files": len(excluded_creds),
            "files": new_receipt_files,
            "sqlite_dbs": new_receipt_dbs,
        }
        atomic_write_json(receipt_path, new_receipt, compact=True, do_fsync=do_meta_fsync)

        # Mark flush pending BEFORE atomic pointer publish so a crash around pointer write is never mistaken for an interrupted pre-publish copy
        pending_flush.parent.mkdir(parents=True, exist_ok=True)
        pending_flush.write_text(gen_id + "\n", encoding="utf-8")
        # Atomic pointer write BEFORE single final flush barrier (Council M4 Gate #2: pointer itself is durably flushed)
        atomic_write_json(ptr_path, {
            "schema_version": "grail.current.v3",
            "dataset_id": ds_id,
            "generation_id": gen_id,
            "previous_generation": prev_gen,
            "published_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "verified": True,
            "flushed": False,
            "incremental": True,
        }, compact=True, do_fsync=do_meta_fsync)
        if flush_cmd:
            frc, fout = run_hook(flush_cmd, ds_id)
            if frc != 0:
                # Generation is published; only the flush is pending (retried next export).
                inprog_path.unlink(missing_ok=True)
                print(json.dumps({"ok": False, "command": "export", "dataset_id": ds_id, "error": f"flush_barrier_failed_rc={frc}:{fout}"}))
                return 5
        else:
            os.sync()
        pending_flush.unlink(missing_ok=True)
        jdelta_path.unlink(missing_ok=True)
        inprog_path.unlink(missing_ok=True)
        published.append(ds_id)

    has_rc7 = len(deferred_rc7) > 0
    print(json.dumps({
        "ok": not has_rc7,
        "command": "export",
        "generation_id": gen_id,
        "datasets_published": len(published),
        "datasets_deferred_rc7": len(deferred_rc7),
        "files_copied": tot_copied,
        "files_unchanged_skipped": tot_unchanged,
        "files_scrubbed_ok": tot_scrubbed_ok,
        "files_scrub_repaired": tot_scrub_repaired,
        "files_deleted": tot_deleted,
        "credential_files_excluded": tot_excluded_creds,
        "sqlite_dbs_ok": sqlite_ok_count,
        "total_bytes": tot_bytes,
    }, ensure_ascii=False, indent=2))
    return 7 if has_rc7 else 0


def cmd_verify(datasets: list[dict], target_root: Path) -> int:
    verified_ds = verified_files = verified_dbs = 0
    mismatches = []
    sources_missing = []
    for ds in datasets:
        ds_id = ds["dataset_id"]
        _, ds_dir = dataset_data_root(target_root, ds_id)
        ptr_path = ds_dir / ".grail-current.json"
        receipt_path = ds_dir / ".grail-receipt.json"
        current_dir = ds_dir / "current"
        if not ptr_path.exists() or not receipt_path.exists() or not current_dir.exists():
            mismatches.append({"dataset_id": ds_id, "error": "missing current/receipt/pointer"})
            continue
        ptr = json.loads(ptr_path.read_text(encoding="utf-8"))
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        if ptr.get("generation_id") != receipt.get("generation_id"):
            mismatches.append({"dataset_id": ds_id, "error": f"generation_mismatch:ptr={ptr.get('generation_id')},receipt={receipt.get('generation_id')}"})
            continue
        ds_ok = True
        for fentry in receipt.get("files", []):
            fp = current_dir / fentry["rel_path"]
            if not fp.exists() or sha256_file(fp) != fentry["sha256"]:
                mismatches.append({"dataset_id": ds_id, "rel_path": fentry["rel_path"], "error": "missing_or_sha256_mismatch"})
                ds_ok = False
                continue
            if not Path(fentry["source_path"]).exists():
                sources_missing.append(fentry["source_path"])
            verified_files += 1
        for dbentry in receipt.get("sqlite_dbs", []):
            dbp = current_dir / dbentry["rel_path"]
            if not dbp.exists() or sha256_file(dbp) != dbentry["sha256"]:
                mismatches.append({"dataset_id": ds_id, "rel_path": dbentry["rel_path"], "error": "db_missing_or_sha256_mismatch"})
                ds_ok = False
                continue
            conn = sqlite3.connect(Path(os.path.abspath(str(dbp))).as_uri() + "?mode=ro", uri=True)
            try:
                res = conn.execute("PRAGMA integrity_check").fetchall()
                if not res or res[0][0] != "ok":
                    mismatches.append({"dataset_id": ds_id, "rel_path": dbentry["rel_path"], "error": f"integrity={res}"})
                    ds_ok = False
                    continue
            finally:
                conn.close()
            verified_dbs += 1
        if ds_ok:
            verified_ds += 1
    ok_all = len(mismatches) == 0 and verified_ds == len(datasets)
    print(json.dumps({
        "ok": ok_all,
        "command": "verify",
        "datasets_verified": verified_ds,
        "files_verified": verified_files,
        "sqlite_dbs_verified": verified_dbs,
        "mismatches": mismatches[:10],
        "sources_missing": sources_missing[:10],
    }, ensure_ascii=False, indent=2))
    return 0 if ok_all else 1


def cmd_rollback(datasets: list[dict], target_root: Path, allow_local_dir: bool, manifest_path: str | None = None) -> int:
    rolled_back = restored_prev = cleaned_initial = 0
    for ds in datasets:
        ds_id = ds["dataset_id"]
        mnt_dir, ds_dir = dataset_data_root(target_root, ds_id)
        rollback_dir = ds_dir / ".grail-rollback"
        current_dir = ds_dir / "current"
        ptr_path = ds_dir / ".grail-current.json"
        receipt_path = ds_dir / ".grail-receipt.json"
        if not ptr_path.exists():
            continue
        ok_guard, guard_msg = check_mountpoint_shadow_guard(mnt_dir, allow_local_dir)
        if not ok_guard:
            print(json.dumps({"ok": False, "command": "rollback", "dataset_id": ds_id, "error": guard_msg}))
            return 2
        global _STATE_BASE
        _STATE_BASE = _state_base_for_manifest(manifest_path)
        journal_root = Path(os.environ["GRAIL_EXPORT_JOURNAL_DIR"]) if os.environ.get("GRAIL_EXPORT_JOURNAL_DIR") else (_STATE_BASE / "export-journal")
        jdir = journal_root / ds_id
        inprog_path = jdir / "in-progress.json"
        pending_marker = _flush_pending_path(ds_id)
        if inprog_path.exists() and not pending_marker.exists():
            # Crash mid-export: undo the partial generation before considering delta rollback.
            _recover_interrupted_export(ds_dir, current_dir, rollback_dir, jdir)
            inprog_path.unlink(missing_ok=True)
            restored_prev += 1
            rolled_back += 1
            continue
        if inprog_path.exists() and pending_marker.exists():
            inprog_path.unlink(missing_ok=True)
        delta_path = rollback_dir / "delta.json"
        if not delta_path.exists() and (jdir / "delta.json").exists() and inprog_path.exists():
            delta_path = jdir / "delta.json"
        if delta_path.exists():
            delta = json.loads(delta_path.read_text(encoding="utf-8"))
            for rel in delta.get("added_files", []):
                (current_dir / rel).unlink(missing_ok=True)
            for rel in delta.get("saved_files", []):
                src_rb = rollback_dir / "files" / rel
                if src_rb.exists():
                    dst = current_dir / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src_rb, dst)
            prev_rcp = rollback_dir / "prev-receipt.json"
            if prev_rcp.exists():
                shutil.copy2(prev_rcp, receipt_path)
                atomic_write_json(ptr_path, {
                    "schema_version": "grail.current.v3",
                    "dataset_id": ds_id,
                    "generation_id": delta.get("previous_generation"),
                    "previous_generation": None,
                    "rolled_back_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                    "verified": True,
                })
                restored_prev += 1
            else:
                shutil.rmtree(current_dir, ignore_errors=True)
                receipt_path.unlink(missing_ok=True)
                ptr_path.unlink(missing_ok=True)
                cleaned_initial += 1
            shutil.rmtree(rollback_dir, ignore_errors=True)
        rolled_back += 1

    print(json.dumps({
        "ok": True,
        "command": "rollback",
        "datasets_rolled_back": rolled_back,
        "restored_previous_generation": restored_prev,
        "cleaned_initial_export": cleaned_initial,
        "originals_untouched": True,
    }, ensure_ascii=False, indent=2))
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="Keelstate incremental copy-only Tier-1 migration v3")
    p.add_argument("command", choices=["dry-run", "export", "verify", "rollback"])
    p.add_argument("--manifest", default=DEFAULT_MANIFEST)
    p.add_argument("--target-root", default=DEFAULT_TARGET_ROOT)
    p.add_argument("--dataset", action="append")
    p.add_argument("--allow-local-dir", action="store_true")
    p.add_argument("--promote-cmd", default=None)
    p.add_argument("--flush-cmd", default=None)
    p.add_argument("--full-hash-check", action="store_true", help="Bypass mtime+size skip and verify SHA-256 of source+replica (repair mismatches)")
    p.add_argument("--scrub-hash-max", type=int, default=0, help="Cheap periodic hash scrub: verify SHA-256 of up to N unchanged files per run")
    p.add_argument("--scrub-offset", type=int, default=None, help="Deterministic scrub bucket offset (default: UTC day number)")
    args = p.parse_args()

    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    datasets = select_datasets(manifest, args.dataset)
    target_root = Path(args.target_root)

    if args.command == "dry-run":
        return cmd_dry_run(manifest, datasets, target_root, args.allow_local_dir)
    if args.command == "export":
        return cmd_export(manifest, datasets, target_root, args.allow_local_dir, args.promote_cmd, args.flush_cmd, args.manifest,
                          full_hash_check=args.full_hash_check, scrub_hash_max=args.scrub_hash_max, scrub_offset=args.scrub_offset)
    if args.command == "verify":
        return cmd_verify(datasets, target_root)
    if args.command == "rollback":
        return cmd_rollback(datasets, target_root, args.allow_local_dir, args.manifest)
    return 2


if __name__ == "__main__":
    sys.exit(main())
