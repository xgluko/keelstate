#!/usr/bin/env python3
"""Stable interface for applying a tuned ZFS property profile (per-dataset props + global ARC).

Inputs (read-only, produced by other fronts):
  * ks_zfs_tuner.py plan JSON: keys global_arc_params and dataset_profiles
    (classes workspace / sqlite / archive).
  * PROPS-CANDIDATES.json v1.0: universal_defaults + pareto_candidates[].props.

Contract (schema keelstate.zfs.profile.v1):
    {"schema": "keelstate.zfs.profile.v1", "profile_id": "...", "source": "tuner-plan|props-candidates",
     "dataset_props": {...}, "arc": {"runtime": {...}, "load_time": {...}}}

Safety rules:
  * Only allowlisted dataset properties are applied; creation-time/structural properties
    (encryption, keyformat, keylocation, mountpoint, canmount, casesensitivity, normalization,
    utf8only, volblocksize, ashift) are reported as skipped, never set.
  * sync=disabled is always rejected.
  * Dry-run by default; execute=True writes a rollback state file first.
  * ARC runtime params are written to sysfs only with apply_arc=True; load-time-only params are
    reported, never written.
"""
from __future__ import annotations

import json
import os
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import re
from backends.base import BackendConfigError, validate_zfs_dataset_path

_PROP_VAL_RE = re.compile(r"^[A-Za-z0-9_.:/+,-]{1,128}$")
from backends.zfs import ZfsRunner

PROFILE_SCHEMA = "keelstate.zfs.profile.v1"

ALLOWED_DATASET_PROPS = frozenset({
    "recordsize", "compression", "atime", "relatime", "xattr", "dnodesize", "logbias",
    "redundant_metadata", "sync", "primarycache", "secondarycache", "prefetch", "direct",
    "dedup", "special_small_blocks", "checksum",
})
ARC_RUNTIME_PARAMS = frozenset({
    "zfs_arc_max", "zfs_arc_min", "zfs_arc_meta_balance", "zfs_arc_dnode_limit",
    "zfs_arc_dnode_limit_percent", "zfs_arc_sys_free", "zfs_arc_pc_percent",
    "zfs_arc_shrinker_limit", "zfs_arc_evict_batches_limit", "zfs_compressed_arc_enabled",
    "zfs_prefetch_disable", "l2arc_noprefetch", "l2arc_mfuonly", "l2arc_write_max", "l2arc_meta_percent",
})
ARC_LOAD_TIME_PARAMS = frozenset({"zfs_arc_shrinker_seeks", "zfs_arc_evict_threads"})


@dataclass
class TunedProfile:
    profile_id: str
    source: str
    dataset_props: Dict[str, str] = field(default_factory=dict)
    arc_runtime: Dict[str, int] = field(default_factory=dict)
    arc_load_time: Dict[str, int] = field(default_factory=dict)
    skipped: Dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema": PROFILE_SCHEMA, "profile_id": self.profile_id, "source": self.source,
            "dataset_props": dict(self.dataset_props),
            "arc": {"runtime": dict(self.arc_runtime), "load_time": dict(self.arc_load_time)},
            "skipped": dict(self.skipped),
        }


def _split_props(props: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, str]]:
    ok: Dict[str, str] = {}
    skipped: Dict[str, str] = {}
    for k, v in props.items():
        k = str(k)
        if k == "sync" and str(v).lower() == "disabled":
            raise BackendConfigError("Profile sets sync=disabled; refused (durability)")
        if k in ALLOWED_DATASET_PROPS:
            ok[k] = str(v)
        else:
            skipped[k] = str(v)
    return ok, skipped


def _split_arc(params: Dict[str, Any]) -> Tuple[Dict[str, int], Dict[str, int]]:
    rt: Dict[str, int] = {}
    lt: Dict[str, int] = {}
    for k, v in (params or {}).items():
        if k in ARC_RUNTIME_PARAMS:
            rt[k] = int(v)
        elif k in ARC_LOAD_TIME_PARAMS:
            lt[k] = int(v)
    return rt, lt


def profile_from_tuner_plan(plan: Dict[str, Any], *, dataset_class: str = "workspace", profile_id: Optional[str] = None) -> TunedProfile:
    profiles = plan.get("dataset_profiles")
    if not isinstance(profiles, dict) or dataset_class not in profiles:
        raise BackendConfigError(f"Tuner plan has no dataset_profiles['{dataset_class}']")
    props, skipped = _split_props(dict(profiles[dataset_class]))
    rt, lt = _split_arc(dict(plan.get("global_arc_params") or {}))
    return TunedProfile(profile_id or f"tuner-{dataset_class}", "tuner-plan", props, rt, lt, skipped)


def profile_from_props_candidates(
    doc: Dict[str, Any], candidate_id: str, *, arc_params: Optional[Dict[str, Any]] = None
) -> TunedProfile:
    raw = doc.get("pareto_candidates")
    if raw is None:  # v3 layout: frontier entries carry ids only; props live in previous_round2 candidates
        raw = (doc.get("previous_round2") or {}).get("pareto_candidates", [])
    cands = {c.get("id"): c for c in raw if isinstance(c, dict)}
    if raw is doc.get("pareto_candidates") or doc.get("universal_defaults") is None:
        doc = {**doc, "universal_defaults": doc.get("universal_defaults") or (doc.get("previous_round2") or {}).get("universal_defaults") or {}}
    if candidate_id not in cands:
        raise BackendConfigError(f"Unknown candidate '{candidate_id}'; have {sorted(k for k in cands if k)}")
    merged = dict(doc.get("universal_defaults") or {})
    merged.update(cands[candidate_id].get("props") or {})
    props, skipped = _split_props(merged)
    rt, lt = _split_arc(dict(arc_params or {}))
    return TunedProfile(candidate_id, "props-candidates", props, rt, lt, skipped)


def profile_from_dict(d: Dict[str, Any]) -> TunedProfile:
    if d.get("schema") != PROFILE_SCHEMA:
        raise BackendConfigError(f"Unsupported profile schema {d.get('schema')!r}")
    props, skipped = _split_props(dict(d.get("dataset_props") or {}))
    arc = d.get("arc") or {}
    rt, lt = _split_arc({**dict(arc.get("runtime") or {}), **dict(arc.get("load_time") or {})})
    return TunedProfile(str(d.get("profile_id", "custom")), str(d.get("source", "dict")), props, rt, lt, skipped)


def _atomic_json(path: Path, obj: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".prof-", dir=str(path.parent))
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f, indent=2, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class ZfsProfileApplier:
    """Apply a TunedProfile to datasets (and optionally global ARC) with dry-run and rollback."""

    def __init__(self, runner: ZfsRunner, *, sysfs_dir: str = "/sys/module/zfs/parameters", rollback_dir: str = "/tmp") -> None:
        self.runner = runner
        self.sysfs_dir = Path(sysfs_dir)
        self.rollback_dir = Path(rollback_dir)

    def _get(self, ds: str, prop: str) -> Optional[str]:
        r = self.runner.run(["zfs", "get", "-Hp", "-o", "value", prop, ds], check=False)
        return r.stdout.strip() if r.returncode == 0 else None

    def _get_with_source(self, ds: str, prop: str) -> Tuple[Optional[str], Optional[str]]:
        r = self.runner.run(["zfs", "get", "-Hp", "-o", "value,source", prop, ds], check=False)
        if r.returncode != 0:
            return None, None
        parts = r.stdout.strip().split("\t")
        return (parts[0] if parts else None), (parts[1] if len(parts) > 1 else None)

    @staticmethod
    def _check_profile(profile: TunedProfile) -> None:
        for k, v in profile.dataset_props.items():
            if k not in ALLOWED_DATASET_PROPS:
                raise BackendConfigError(f"Profile property '{k}' is not allowlisted; refused")
            if k == "sync" and str(v).lower() == "disabled":
                raise BackendConfigError("Profile sets sync=disabled; refused (durability)")
            if not _PROP_VAL_RE.match(str(v)):
                raise BackendConfigError(f"Profile property '{k}' has unsafe value: {v!r}")
        for k in profile.arc_runtime:
            if k not in ARC_RUNTIME_PARAMS:
                raise BackendConfigError(f"ARC parameter '{k}' is not a runtime-settable allowlisted parameter; refused")

    def plan(self, datasets: List[str], profile: TunedProfile, *, apply_arc: bool = False) -> Dict[str, Any]:
        self._check_profile(profile)
        changes = []
        for ds in datasets:
            validate_zfs_dataset_path(ds)
            for p, v in sorted(profile.dataset_props.items()):
                cur = self._get(ds, p)
                if cur != v:
                    changes.append({"dataset": ds, "prop": p, "from": cur, "to": v})
        arc = []
        if apply_arc:
            for k, v in sorted(profile.arc_runtime.items()):
                p = self.sysfs_dir / k
                cur = p.read_text().strip() if p.exists() else None
                if cur != str(v):
                    arc.append({"param": k, "from": cur, "to": v})
        return {
            "profile_id": profile.profile_id, "dataset_changes": changes, "arc_changes": arc,
            "skipped_props": profile.skipped, "load_time_only_arc": profile.arc_load_time,
        }

    def apply(self, datasets: List[str], profile: TunedProfile, *, execute: bool = False, apply_arc: bool = False) -> Dict[str, Any]:
        plan = self.plan(datasets, profile, apply_arc=apply_arc)
        if not execute:
            return {"executed": False, "mode": "dry-run", **plan}
        state = {
            "schema": PROFILE_SCHEMA, "profile_id": profile.profile_id, "created_at": time.time(),
            "prior_dataset_props": [
                dict(zip(("dataset", "prop", "value", "source"),
                         (c["dataset"], c["prop"], *self._get_with_source(c["dataset"], c["prop"]))))
                for c in plan["dataset_changes"]
            ],
            "prior_arc": [{"param": c["param"], "value": c["from"]} for c in plan["arc_changes"]],
        }
        rb = self.rollback_dir / f"ks-zfs-profile-rollback-{int(time.time())}-{os.getpid()}-{uuid.uuid4().hex[:8]}.json"
        _atomic_json(rb, state)
        applied, errors = [], []
        for c in plan["dataset_changes"]:
            r = self.runner.run(["zfs", "set", f"{c['prop']}={c['to']}", c["dataset"]], check=False)
            (applied if r.returncode == 0 else errors).append({**c, "error": r.stderr.strip() or None})
        for c in plan["arc_changes"]:
            try:
                (self.sysfs_dir / c["param"]).write_text(str(c["to"]))
                applied.append(c)
            except OSError as e:
                errors.append({**c, "error": str(e)})
        return {"executed": True, "ok": not errors, "applied": applied, "errors": errors,
                "rollback_state_file": str(rb), "skipped_props": profile.skipped,
                "load_time_only_arc": profile.arc_load_time}

    def rollback(self, state_file: str, *, execute: bool = False) -> Dict[str, Any]:
        """Restore prior dataset properties and ARC params.

        Durability rules: a failed read of the prior state is an error (never turned into inherit);
        a property whose prior source was not local is restored with `zfs inherit` only when its source
        was default or inherited, and with `zfs set` of the recorded effective value when it came from a
        receive; sync=disabled is never restored; after execution the effective sync is verified.
        """
        state = json.loads(Path(state_file).read_text())
        actions, errors = [], []
        for e in state.get("prior_dataset_props", []):
            try:
                validate_zfs_dataset_path(str(e.get("dataset") or ""))
            except BackendConfigError as ex:
                errors.append({"entry": e, "error": str(ex)})
                continue
            prop = e.get("prop")
            if prop not in ALLOWED_DATASET_PROPS:
                errors.append({"entry": e, "error": "property not allowlisted"})
                continue
            src = e.get("source")
            val = e.get("value")
            if val is None or src is None or src == "-":
                errors.append({"entry": e, "error": "prior value/source unknown; refusing to guess"})
                continue
            if prop == "sync" and str(val).lower() == "disabled":
                errors.append({"entry": e, "error": "refusing to restore sync=disabled"})
                continue
            if not _PROP_VAL_RE.match(str(val)):
                errors.append({"entry": e, "error": f"unsafe prior value {val!r}"})
                continue
            if src == "local" or src == "received":
                cmd = ["zfs", "set", f"{prop}={val}", e["dataset"]]
            elif src == "default" or src.startswith("inherited"):
                cmd = ["zfs", "inherit", prop, e["dataset"]]
                if prop == "sync":
                    cmd = ["zfs", "set", f"sync={val}", e["dataset"]]  # pin recorded effective value; parent may now be disabled
            else:
                errors.append({"entry": e, "error": f"unsupported prior source {src!r}"})
                continue
            actions.append(" ".join(cmd))
            if execute:
                r = self.runner.run(cmd, check=False)
                if r.returncode != 0:
                    errors.append({"entry": e, "error": r.stderr.strip()})
                    continue
                if prop == "sync":
                    eff = self._get(e["dataset"], "sync")
                    if eff is None or eff == "disabled":
                        errors.append({"entry": e, "error": f"effective sync after rollback is {eff!r}"})
        for e in state.get("prior_arc", []):
            if e.get("value") is None:
                errors.append({"entry": e, "error": "prior ARC value unknown"})
                continue
            if e.get("param") not in ARC_RUNTIME_PARAMS:
                errors.append({"entry": e, "error": "ARC parameter not allowlisted"})
                continue
            actions.append(f"{e['param']}={e['value']}")
            if execute:
                try:
                    (self.sysfs_dir / e["param"]).write_text(str(e["value"]))
                except OSError as ex:
                    errors.append({"entry": e, "error": str(ex)})
        return {"executed": execute, "ok": not errors, "actions": actions, "errors": errors}
