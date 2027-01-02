#!/usr/bin/env python3
"""Opt-in retention for snapshots created by the ZFS replication daemon."""
from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Set, Tuple

from backends.base import BackendIOError

CYCLE_SNAPSHOT_RE = re.compile(r"ks-repl-[0-9]{8}T[0-9]{6}Z-[0-9]+-[0-9a-f]{6}")


def _read(runner: Any, cmd: List[str]) -> str:
    r = runner.run(cmd, check=False)
    if r.returncode != 0:
        raise BackendIOError(f"Retention aborted: {' '.join(cmd)} failed: {(r.stderr or '').strip()}")
    return r.stdout or ""


def _snapshots(runner: Any, ds: str) -> List[Dict[str, str]]:
    out = _read(runner, ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1",
                         "-o", "name,guid,userrefs,clones", ds])
    rows: List[Dict[str, str]] = []
    for line in out.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if parts[0] == ds:
            continue
        if len(parts) != 4:
            raise BackendIOError(f"Retention aborted: malformed snapshot listing for '{ds}'")
        name, guid, refs, clones = (p.strip() for p in parts)
        if not name.startswith(ds + "@") or not guid.isdigit() or not refs.isdigit():
            raise BackendIOError(f"Retention aborted: malformed snapshot listing for '{ds}': {line!r}")
        rows.append({"name": name, "short": name.split("@", 1)[1], "guid": guid,
                     "userrefs": refs, "clones": clones})
    return rows


def _bookmark_guids(runner: Any, ds: str) -> Set[str]:
    out = _read(runner, ["zfs", "list", "-Hp", "-t", "bookmark", "-d", "1", "-o", "name,guid", ds])
    guids: Set[str] = set()
    for line in out.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if parts[0] == ds:
            continue
        if len(parts) != 2 or not parts[0].startswith(ds + "#") or not parts[1].strip().isdigit():
            raise BackendIOError(f"Retention aborted: malformed bookmark listing for '{ds}'")
        guids.add(parts[1].strip())
    return guids


def _check_quiescent(runner: Any, ds: str) -> None:
    token = _read(runner, ["zfs", "get", "-Hp", "-o", "value", "receive_resume_token", ds]).strip()
    if token != "-":
        raise BackendIOError(f"Retention aborted: '{ds}' has a partial receive or an unknown receive state")


def _held(runner: Any, name: str) -> bool:
    return any(line.strip() for line in _read(runner, ["zfs", "holds", "-H", name]).splitlines())


def _blocked(row: Dict[str, str]) -> bool:
    return int(row["userrefs"]) > 0 or row["clones"] not in ("-", "")


def plan_retention(
    *,
    src_runner: Any,
    dst_runner: Any,
    src_ds: str,
    dst_ds: str,
    keep: int,
    current_guid: str,
    protected_guids: Iterable[str] = (),
) -> Dict[str, Any]:
    """Build a read-only plan. Any unreadable or inconsistent state aborts the whole plan."""
    _check_quiescent(src_runner, src_ds)
    _check_quiescent(dst_runner, dst_ds)
    state = _read(dst_runner, ["zfs", "get", "-Hp", "-o", "value", "mounted,readonly", dst_ds]).split()
    if len(state) != 2 or not (state[0] == "no" or (state[0] == "yes" and state[1] == "on")):
        raise BackendIOError(f"Retention aborted: destination '{dst_ds}' is writable or its state is unknown")

    src = _snapshots(src_runner, src_ds)
    dst = _snapshots(dst_runner, dst_ds)
    src_marks = _bookmark_guids(src_runner, src_ds)
    dst_marks = _bookmark_guids(dst_runner, dst_ds)
    protected: Set[str] = set(protected_guids) | src_marks | dst_marks | {current_guid}

    src_by_guid = {s["guid"]: s for s in src}
    dst_by_guid = {s["guid"]: s for s in dst}
    dst_common = [s for s in dst if s["guid"] in src_by_guid]
    src_common = [s for s in src if s["guid"] in dst_by_guid]
    if not dst_common or not src_common or current_guid not in src_by_guid or current_guid not in dst_by_guid:
        raise BackendIOError("Retention aborted: no verified common replication base")
    protected.add(dst_common[-1]["guid"])
    protected.add(src_common[-1]["guid"])

    # Never remove the newest snapshot of either dataset (needed for provenance), nor the newest N cycle snapshots.
    for side in (src, dst):
        if side:
            protected.add(side[-1]["guid"])
        cycles = [s for s in side if CYCLE_SNAPSHOT_RE.fullmatch(s["short"])]
        for s in cycles[-keep:]:
            protected.add(s["guid"])

    current_src = next(i for i, s in enumerate(src) if s["guid"] == current_guid)
    current_dst = next(i for i, s in enumerate(dst) if s["guid"] == current_guid)
    dst_index = {s["guid"]: i for i, s in enumerate(dst)}

    candidates: List[Dict[str, str]] = []
    skipped: Dict[str, str] = {}
    for i, s in enumerate(src):
        if not CYCLE_SNAPSHOT_RE.fullmatch(s["short"]):
            continue
        guid = s["guid"]
        d = dst_by_guid.get(guid)
        reason = None
        if guid in protected:
            reason = "protected"
        elif d is None or not CYCLE_SNAPSHOT_RE.fullmatch(d["short"]):
            # May belong to another peer or be an unreplicated snapshot.
            reason = "not_on_both_sides"
        elif i >= current_src or dst_index[guid] >= current_dst:
            reason = "not_older_than_current"
        elif _blocked(s) or _blocked(d):
            reason = "held_or_cloned"
        elif _held(src_runner, s["name"]) or _held(dst_runner, d["name"]):
            reason = "held_or_cloned"
        if reason:
            skipped[s["name"]] = reason
        else:
            candidates.append({"guid": guid, "source": s["name"], "destination": d["name"]})
    return {"candidates": candidates, "skipped": skipped}


def apply_retention(
    *,
    src_runner: Any,
    dst_runner: Any,
    src_ds: str,
    dst_ds: str,
    keep: int,
    current_guid: str,
    dry_run: bool = False,
    protected_guids: Iterable[str] = (),
    fence_check: Any = None,
) -> Dict[str, Any]:
    protected = set(protected_guids)
    plan = plan_retention(src_runner=src_runner, dst_runner=dst_runner, src_ds=src_ds, dst_ds=dst_ds,
                          keep=keep, current_guid=current_guid, protected_guids=protected)
    result: Dict[str, Any] = {
        "ok": True,
        "dry_run": dry_run,
        "keep": keep,
        "would_destroy": [n for c in plan["candidates"] for n in (c["destination"], c["source"])] if dry_run else [],
        "destroyed": [],
        "skipped": dict(plan["skipped"]),
        "errors": [],
    }
    if dry_run:
        return result

    for c in plan["candidates"]:
        try:
            if fence_check is not None:
                fence_check()
            _check_quiescent(src_runner, src_ds)
            _check_quiescent(dst_runner, dst_ds)
            marks = _bookmark_guids(src_runner, src_ds) | _bookmark_guids(dst_runner, dst_ds)
            if c["guid"] in marks:
                result["skipped"][c["source"]] = "protected"
                continue
            sides: List[Tuple[Any, str]] = [(dst_runner, c["destination"]), (src_runner, c["source"])]
            safe = True
            for runner, name in sides:
                vals = _read(runner, ["zfs", "get", "-Hp", "-o", "value", "guid,userrefs,clones", name]).splitlines()
                vals = [v.strip() for v in vals]
                if len(vals) != 3 or vals[0] != c["guid"] or vals[1] != "0" or vals[2] != "-" or _held(runner, name):
                    safe = False
            if not safe:
                result["skipped"][c["source"]] = "changed_held_or_cloned"
                continue
            for runner, name in sides:
                # Plain destroy: ZFS refuses if the snapshot is held or has clones.
                _read(runner, ["zfs", "destroy", name])
                result["destroyed"].append(name)
        except Exception as e:
            result["ok"] = False
            result["errors"].append(str(e))
            break
    return result
