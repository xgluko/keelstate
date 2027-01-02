#!/usr/bin/env -S python3 -S
"""
grailctl — Frozen coordinator contract CLI adapter for Keelstate (ZeroFS-on-R2).
Stdlib-only Python 3.11+. Always emits exactly ONE JSON object on stdout; diagnostics on stderr.

Exit codes:
  0  success
  2  invalid arguments or config
  3  missing/rejected credentials, wrong ZeroFS password, or missing prerequisites
  4  epoch conflict, fenced writer, or owned by another host
  5  timeout or unknown remote outcome (reconcile with status before retrying)
  6  local mount or daemon failure
  7  admission control refused (max mounts, MemAvailable floor, or R2 Class A hard limit)
  8  PITR ring epoch is ahead of owner.json (run promote to catch up)
  9  PITR check timed out
  10 PITR dataset is not initialized
"""
import contextlib
import datetime
import hashlib
import json
import math
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

if TYPE_CHECKING:
    import argparse

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
LIB_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "lib"))
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)

import bot_ws_lib as lib
import r2_usage
import s3_epoch

pitr_lib = None
_PITR_IMPORT_ERR = None


_site_ready = not sys.flags.no_site


def _ensure_site() -> None:
    """Enable installed packages once, only for commands that need them."""
    global _site_ready
    if not _site_ready:
        import site
        site.main()
        _site_ready = True


def _pitr_available() -> bool:
    global pitr_lib, _PITR_IMPORT_ERR
    if pitr_lib is None and _PITR_IMPORT_ERR is None:
        try:
            _ensure_site()
            import pitr_lib
        except Exception as exc:
            _PITR_IMPORT_ERR = str(exc)
    return pitr_lib is not None


DEFAULT_R2_CONFIG_PATH = os.path.join(os.path.expanduser("~"), ".config", "grail", "r2-config.json")


def _transient_storage_cause(exc: BaseException) -> bool:
    """True when exc or one of its causes is a transient S3/network failure.

    Uses exception types and the structured ``transient_storage`` attribute set
    where PITR raises HTTP failures, never the message text.
    """
    seen = set()
    cur = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, s3_epoch.S3RemoteTimeoutError) or getattr(cur, "transient_storage", False) is True:
            return True
        cur = cur.__cause__ or (None if cur.__suppress_context__ else cur.__context__)
    return False


def _transient_extra(exc: BaseException) -> Optional[Dict[str, Any]]:
    return {"transient": True} if _transient_storage_cause(exc) else None


class GrailError(Exception):
    def __init__(self, message: str, exit_code: int = 6, reason: Optional[str] = None, extra: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.reason = reason
        self.extra = extra or {}


def _emit(payload: Dict[str, Any], cfg_for_redact: Optional[Dict[str, Any]] = None) -> None:
    def public(value):
        # Internally, uninitialized datasets block mounting; externally they are not alerts.
        if isinstance(value, dict):
            result = {k: public(v) for k, v in value.items()}
            if result.get("reason") == "not_initialized" and "alert" in result:
                result["alert"] = False
            return result
        if isinstance(value, list):
            return [public(v) for v in value]
        return value

    txt = json.dumps(public(payload), indent=2)
    if cfg_for_redact:
        txt = lib.redact_secrets(txt, cfg_for_redact)
    print(txt)


def _sudo_nopass_available() -> bool:
    try:
        r = subprocess.run(["sudo", "-n", "true"], capture_output=True, timeout=3, env=lib.sanitized_child_env())
        return r.returncode == 0
    except Exception:
        return False


def _resolve_guard_mode(requested: str) -> str:
    m = (requested or "auto").strip().lower()
    if m == "auto":
        return "sudo" if _sudo_nopass_available() else "rootless"
    if m in ("sudo", "rootless", "none"):
        return m
    raise GrailError(f"Invalid guard_mode: {requested!r}", exit_code=2, reason="invalid_config")


class _ConfigObject(dict):
    pass


def _json_config_object(pairs):
    obj = _ConfigObject()
    duplicates = []
    for key, value in pairs:
        if key in obj:
            duplicates.append(key)
        obj[key] = value
    obj.duplicates = duplicates
    return obj


_config_warnings: Dict[str, None] = {}
_emitted_config_warnings = set()


def _collect_pitr_config_warnings(raw: Dict[str, Any]) -> None:
    """Queue warnings for commonly mistaken PITR settings; never print config values."""
    if "pitr" in raw or "pitr_enabled" in raw:
        for key in ("pitr", "pitr_enabled"):
            if key in raw:
                _config_warnings[
                    f"[grailctl] WARN config: top-level {key!r} is ignored; "
                    'set "pitr_enabled": true or false inside each dataset'
                ] = None
    datasets = raw.get("datasets")
    if isinstance(datasets, dict):
        for dsid, d in datasets.items():
            if "pitr" in d:
                _queue_dataset_pitr_warning(dsid)
    elif isinstance(datasets, list):
        for d in datasets:
            if "pitr" in d:
                _queue_dataset_pitr_warning(d.get("id"))


def _queue_dataset_pitr_warning(dsid) -> None:
    _config_warnings[
        f"[grailctl] WARN config: dataset {dsid!r} key 'pitr' is ignored; "
        'use "pitr_enabled": true or false inside this dataset'
    ] = None


def _emit_config_warnings(cfg: Optional[Dict[str, Any]]) -> None:
    for warning in _config_warnings:
        if warning not in _emitted_config_warnings:
            print(lib.redact_secrets(warning, cfg), file=sys.stderr)
            _emitted_config_warnings.add(warning)
    _config_warnings.clear()


def _load_raw_config(config_path: Optional[str]) -> Dict[str, Any]:
    cpath = config_path or os.environ.get("GRAIL_CONFIG")
    if not cpath:
        return {}
    if not os.path.exists(cpath):
        raise GrailError(f"Config file not found: {cpath}", exit_code=2, reason="config_not_found")
    try:
        with open(cpath, "rb") as f:
            raw = f.read()
        if cpath.endswith(".toml"):
            import tomllib
            loaded = tomllib.loads(raw.decode("utf-8"))
        else:
            loaded = json.loads(raw.decode("utf-8"), object_pairs_hook=_json_config_object)
    except Exception as e:
        raise GrailError(f"Failed to parse config '{cpath}': {e}", exit_code=2, reason="invalid_config") from e
    if not isinstance(loaded, dict):
        raise GrailError(f"Config '{cpath}' must be an object", exit_code=2, reason="invalid_config")
    _validate_dataset_inventory(loaded, cpath)
    _collect_pitr_config_warnings(loaded)
    return loaded


def _validate_dataset_inventory(raw: Dict[str, Any], cpath: str) -> None:
    if "datasets" not in raw:
        return

    def fail(message):
        raise GrailError(f"Invalid datasets in config '{cpath}': {message}", exit_code=2, reason="invalid_config")

    if "datasets" in getattr(raw, "duplicates", []):
        fail("duplicate 'datasets' key")
    datasets = raw["datasets"]
    seen = set()

    def check(dsid):
        if not isinstance(dsid, str) or not dsid.strip():
            fail(f"dataset id must be a non-empty string, got {dsid!r}")
        if dsid in (".", "..") or "/" in dsid or chr(92) in dsid or any(ord(c) < 32 for c in dsid):
            fail(f"dataset id {dsid!r} is not a valid single path component")
        if dsid in seen:
            fail(f"duplicate dataset id {dsid!r}")
        seen.add(dsid)

    if isinstance(datasets, list):
        for item in datasets:
            if not isinstance(item, dict):
                fail(f"dataset entry must be an object, got {item!r}")
            if getattr(item, "duplicates", []):
                fail(f"duplicate field {item.duplicates[0]!r} in dataset entry")
            check(item.get("id"))
    elif isinstance(datasets, dict):
        duplicates = getattr(datasets, "duplicates", [])
        if duplicates:
            fail(f"duplicate dataset id {duplicates[0]!r}")
        for key, item in datasets.items():
            check(key)
            if not isinstance(item, dict):
                fail(f"dataset entry {key!r} must be an object")
            if getattr(item, "duplicates", []):
                fail(f"duplicate field {item.duplicates[0]!r} in dataset entry {key!r}")
            if "id" in item and (not isinstance(item["id"], str) or item["id"] != key):
                fail(f"dataset entry {key!r} has inconsistent id {item['id']!r}")
    elif datasets is not None:
        fail("'datasets' must be a list or an object")


def _load_r2_config(r2_config_path: Optional[str]) -> Dict[str, Any]:
    """Load optional r2-config.json (endpoint, region, prefix, proton_pass vault/item/fields).
    Never hardcodes an account; path is overridable via --r2-config or GRAIL_R2_CONFIG.
    """
    explicit = r2_config_path or os.environ.get("GRAIL_R2_CONFIG")
    if explicit and explicit.lower() in ("none", "off", "false"):
        return {}
    path = explicit or (DEFAULT_R2_CONFIG_PATH if os.path.exists(DEFAULT_R2_CONFIG_PATH) else "")
    if not path:
        return {}
    if not os.path.exists(path):
        if explicit:
            raise GrailError(f"R2 config file not found: {path}", exit_code=2, reason="config_not_found")
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception as e:
        if explicit:
            raise GrailError(f"Failed to parse R2 config '{path}': {e}", exit_code=2, reason="invalid_config") from e
        return {}


def _find_dataset_cfg(raw_cfg: Dict[str, Any], dataset_id: str) -> Dict[str, Any]:
    datasets = raw_cfg.get("datasets") or []
    if isinstance(datasets, list):
        for item in datasets:
            if isinstance(item, dict) and item.get("id") == dataset_id:
                return dict(item)
    elif isinstance(datasets, dict) and dataset_id in datasets:
        d = dict(datasets[dataset_id])
        d.setdefault("id", dataset_id)
        return d
    return {"id": dataset_id}


def _sqlite_lane_setting(raw, ds, key, default):
    val = default
    for src in (raw, ds):
        lane = src.get("sqlite_lane")
        if isinstance(lane, dict) and lane.get(key) is not None:
            val = lane[key]
    return val


def _resolve_sqlite_keep_previous(args, raw, ds) -> int:
    val = getattr(args, "keep_previous", None)
    if val is None:
        ev = os.environ.get("GRAIL_SQLITE_LANE_KEEP_PREVIOUS")
        val = ev if ev not in (None, "") else _sqlite_lane_setting(raw, ds, "keep_previous", 2)
    try:
        if isinstance(val, bool) or (isinstance(val, float) and not val.is_integer()):
            raise ValueError()
        n = int(val)
        if n < 0:
            raise ValueError()
    except (TypeError, ValueError):
        raise GrailError(f"sqlite_lane keep_previous must be an integer >= 0, got {val!r}", exit_code=2, reason="invalid_config")
    return n


def _resolve_sqlite_auto_gc(args, raw, ds) -> bool:
    if getattr(args, "no_auto_gc", False):
        return False
    val = _sqlite_lane_setting(raw, ds, "auto_gc", True)
    if isinstance(val, str):
        return val.strip().lower() not in ("0", "false", "no", "off")
    return bool(val)


def _is_pitr_enabled(ds: Dict[str, Any]) -> bool:
    v = ds.get("pitr_enabled", False)
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "yes", "on")
    return bool(v)


def _env_int(name: str, default: Optional[int]) -> Optional[int]:
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    try:
        return int(v)
    except ValueError as e:
        raise GrailError(f"Invalid integer in {name}={v!r}", exit_code=2, reason="invalid_config") from e


def _env_float(name: str, default: Optional[float]) -> Optional[float]:
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    try:
        return float(v)
    except ValueError as e:
        raise GrailError(f"Invalid float in {name}={v!r}", exit_code=2, reason="invalid_config") from e

def _sqlite_bool(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        v = value.strip().lower()
        if v in ("1", "true", "yes", "on"):
            return True
        if v in ("0", "false", "no", "off"):
            return False
    raise GrailError(f"{name} must be a boolean, got {value!r}", exit_code=2, reason="invalid_config")


def _resolve_sqlite_enabled(args, raw, ds) -> bool:
    """Precedence: --enable-sqlite-lane > env > per-dataset > global > False.

    An explicit false at a higher-precedence level disables a lower-level true (R-07).
    """
    if bool(getattr(args, "enable_sqlite_lane", False)):
        return True
    env = os.environ.get("GRAIL_SQLITE_LANE_ENABLED")
    if env is not None and env.strip() != "":
        return _sqlite_bool(env, "GRAIL_SQLITE_LANE_ENABLED")
    for src in (ds, raw):
        lane = src.get("sqlite_lane") if isinstance(src, dict) else None
        if isinstance(lane, dict) and lane.get("enabled") is not None:
            return _sqlite_bool(lane.get("enabled"), "sqlite_lane.enabled")
    return False


def _resolve_sqlite_interval(raw, ds) -> float:
    """Tolerant parsing of interval_secs: accepts ints, floats and numeric strings (R-07)."""
    val: Any = 5
    for src in (raw, ds):
        lane = src.get("sqlite_lane") if isinstance(src, dict) else None
        if isinstance(lane, dict) and lane.get("interval_secs") not in (None, ""):
            val = lane.get("interval_secs")
    env = os.environ.get("GRAIL_SQLITE_LANE_INTERVAL_SECS")
    if env is not None and env.strip() != "":
        val = env
    try:
        if isinstance(val, bool):
            raise ValueError()
        secs = float(val)
    except (TypeError, ValueError):
        raise GrailError(f"sqlite_lane interval_secs must be a positive number, got {val!r}", exit_code=2, reason="invalid_config")
    if not (secs > 0) or secs != secs or secs == float("inf"):
        raise GrailError(f"sqlite_lane interval_secs must be a positive number, got {val!r}", exit_code=2, reason="invalid_config")
    return secs


def _resolve_config(args, dataset_override: Optional[str] = None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    raw = _load_raw_config(getattr(args, "config", None))
    r2_file = _load_r2_config(getattr(args, "r2_config", None))
    ds_id = dataset_override if dataset_override is not None else getattr(args, "dataset", None)
    ds = _find_dataset_cfg(raw, ds_id) if ds_id else {}

    r2 = raw.get("r2") if isinstance(raw.get("r2"), dict) else {}
    adm = raw.get("admission") if isinstance(raw.get("admission"), dict) else {}
    bud = raw.get("budget") if isinstance(raw.get("budget"), dict) else {}
    pp_file = r2_file.get("proton_pass") if isinstance(r2_file.get("proton_pass"), dict) else {}
    pp_fields_file = pp_file.get("fields") if isinstance(pp_file.get("fields"), dict) else {}
    pp_fields_cfg = r2.get("pp_fields") if isinstance(r2.get("pp_fields"), dict) else {}

    host_id = os.environ.get("GRAIL_HOST_ID") or raw.get("host_id") or os.uname().nodename
    if not (getattr(args, "registry_dir", None) or os.environ.get("GRAIL_REGISTRY_DIR") or raw.get("registry_dir")):
        if not isinstance(host_id, str) or not lib.safe_dataset_id(host_id):
            raise GrailError("host_id must be a single safe path component when using the default registry directory",
                             exit_code=2, reason="invalid_config")
    registry_dir = (
        getattr(args, "registry_dir", None)
        or os.environ.get("GRAIL_REGISTRY_DIR")
        or raw.get("registry_dir")
        or os.path.join(tempfile.gettempdir(), f"grail-state-{os.getuid()}", host_id)
    )
    runtime_dir = (
        getattr(args, "runtime_dir", None)
        or os.environ.get("GRAIL_RUNTIME_DIR")
        or raw.get("runtime_dir")
        or lib.default_runtime_dir()
    )
    mount_root = (
        getattr(args, "mount_root", None)
        or os.environ.get("GRAIL_MOUNT_ROOT")
        or raw.get("mount_root")
        or os.path.join(tempfile.gettempdir(), f"grail-mnt-{os.getuid()}")
    )
    zerofs_bin = os.environ.get("GRAIL_ZEROFS_BIN") or os.environ.get("BOT_WS_ZEROFS_BIN") or raw.get("zerofs_bin") or lib.DEFAULT_ZEROFS_BIN
    bot_ws_bin = os.environ.get("GRAIL_BOT_WS_BIN") or raw.get("bot_ws_bin") or os.path.join(SCRIPT_DIR, "bot-ws")
    pp_bin = getattr(args, "pp_bin", None) or os.environ.get("GRAIL_PP_BIN") or os.environ.get("PP_BIN") or raw.get("pp_bin") or shutil.which("pp") or ""

    endpoint = (
        os.environ.get("GRAIL_R2_ENDPOINT")
        or os.environ.get("BOT_WS_S3_ENDPOINT")
        or r2.get("endpoint")
        or r2_file.get("endpoint")
        or ""
    )
    bucket = (
        os.environ.get("GRAIL_R2_BUCKET")
        or r2.get("bucket")
        or (r2_file.get("planned_buckets") or {}).get("prod_personal")
        or ""
    )
    region = (
        os.environ.get("GRAIL_R2_REGION")
        or os.environ.get("BOT_WS_REGION")
        or r2.get("region")
        or r2_file.get("region")
        or "auto"
    )
    prefix = (
        os.environ.get("GRAIL_R2_PREFIX")
        or ds.get("prefix")
        or r2.get("prefix")
        or r2_file.get("prefix")
        or "keelstate/v1"
    )
    allow_http_raw = os.environ.get("GRAIL_ALLOW_HTTP") or os.environ.get("BOT_WS_ALLOW_HTTP")
    if allow_http_raw is None:
        allow_http_val = r2.get("allow_http")
        if allow_http_val is None:
            allow_http = endpoint.startswith("http://")
        else:
            allow_http = bool(allow_http_val) if isinstance(allow_http_val, bool) else str(allow_http_val).lower() == "true"
    else:
        allow_http = str(allow_http_raw).lower() in ("1", "true", "yes")

    # Configurable Proton Pass vault/item/fields (no hardcoded account)
    pp_vault = (
        os.environ.get("GRAIL_PP_VAULT")
        or r2.get("pp_vault")
        or pp_file.get("vault")
        or ""
    )
    pp_item = (
        os.environ.get("GRAIL_PP_ITEM")
        or r2.get("pp_item")
        or pp_file.get("item")
        or pp_file.get("planned_item")
        or ""
    )
    pp_ak_field = pp_fields_cfg.get("access_key_id") or pp_fields_file.get("access_key_id") or "access_key_id"
    pp_sk_field = pp_fields_cfg.get("secret_access_key") or pp_fields_file.get("secret_access_key") or "secret_access_key"

    # Guard mode: CLI > env > dataset > top-level > auto
    req_guard = (
        getattr(args, "guard_mode", None)
        or os.environ.get("GRAIL_GUARD_MODE")
        or ds.get("guard_mode")
        or raw.get("guard_mode")
        or ("sudo" if ds.get("sudo_mount") is True else ("rootless" if ds.get("sudo_mount") is False else "auto"))
    )

    # Secrets from environment (populated directly, via GRAIL_BUNDLE, or via pp run --env-file)
    bundle_raw = os.environ.get("GRAIL_BUNDLE") or ""
    bundle_ak, bundle_sk, bundle_mk = "", "", ""
    if bundle_raw:
        try:
            bundle_ak, bundle_sk, bundle_mk = lib.parse_grail_bundle(bundle_raw)
        except ValueError as e:
            raise GrailError(str(e), exit_code=3, reason="invalid_bundle") from e

    ak = os.environ.get("AWS_ACCESS_KEY_ID") or os.environ.get("BOT_WS_ACCESS_KEY") or bundle_ak
    sk = os.environ.get("AWS_SECRET_ACCESS_KEY") or os.environ.get("BOT_WS_SECRET_KEY") or bundle_sk
    master_key = os.environ.get("GRAIL_MASTER_KEY") or bundle_mk

    pw = ""
    if ds_id:
        suf = lib.normalize_ws_env_suffix(ds_id)
        pw = os.environ.get(f"ZEROFS_PASSWORD_{suf}") or os.environ.get(f"BOT_WS_PASSWORD_{suf}") or ""
    if not pw:
        pw = os.environ.get("ZEROFS_PASSWORD") or os.environ.get("BOT_WS_PASSWORD") or ""
    if not pw and master_key and ds_id:
        pw = lib.derive_volume_password(master_key, ds_id)

    s3_url = f"s3://{bucket}/{prefix.strip('/')}" if (bucket and prefix.strip("/")) else (f"s3://{bucket}" if bucket else "")
    idle_unmount_secs = _env_int(
        "GRAIL_IDLE_UNMOUNT_SECS",
        int(ds.get("idle_unmount_secs", raw.get("idle_unmount_secs", 0)) or 0),
    ) or 0

    sync_profile = getattr(args, "profile", None)
    if sync_profile is None:
        sync_profile = ds.get("sync_profile", raw.get("sync_profile", "default"))
    if sync_profile not in ("default", "mirror"):
        raise GrailError(f"Invalid sync_profile: {sync_profile!r} (expected 'default' or 'mirror')", exit_code=2, reason="invalid_config")
    default_flush_secs = 300 if sync_profile == "mirror" else 10
    if sync_profile == "mirror":
        # Top-level config flush_secs (e.g. 10s for default profile) must NOT silently drag
        # mirror profile down to 10s; honor explicit per-dataset flush_secs, mirror_flush_secs,
        # or GRAIL_MIRROR_FLUSH_SECS (clamped [10, 900], default 300s).
        if ds.get("flush_secs") is not None:
            resolved_flush_secs = int(ds["flush_secs"])
        else:
            env_mf = _env_int("GRAIL_MIRROR_FLUSH_SECS", None)
            raw_mf = raw.get("mirror_flush_secs")
            resolved_flush_secs = int(env_mf if env_mf is not None else (raw_mf if raw_mf is not None else 300))
        resolved_flush_secs = max(10, min(900, resolved_flush_secs))
    else:
        resolved_flush_secs = int(ds.get("flush_secs", raw.get("flush_secs", default_flush_secs)))

    # Mirror profile resource & reclaim defaults (untouched in default profile)
    reclaim_dead_pct = ds.get("reclaim_dead_pct", raw.get("reclaim_dead_pct", 35 if sync_profile == "mirror" else None))
    max_repacks = ds.get("max_concurrent_repacks", raw.get("max_concurrent_repacks", 1 if sync_profile == "mirror" else None))
    max_compactions = ds.get("max_concurrent_compactions", raw.get("max_concurrent_compactions", 2 if sync_profile == "mirror" else None))

    # Opt-in ZeroFS patched binary cost-tuning knobs (stock ZeroFS ignores unknown env vars safely)
    raw_tuning = ds.get("zerofs_cost_tuning", raw.get("zerofs_cost_tuning", False))
    cli_tuning = bool(getattr(args, "cost_tuning", False))
    env_tuning = str(os.environ.get("GRAIL_ZEROFS_COST_TUNING", "")).strip().lower() in ("1", "true", "yes")
    def _to_bool(v: Any) -> bool:
        if isinstance(v, bool):
            return v
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on")
        return bool(v)
    if isinstance(raw_tuning, dict):
        cost_tuning_cfg: Dict[str, Any] = dict(raw_tuning)
        cost_tuning_enabled = _to_bool(cost_tuning_cfg.get("enabled", True)) or cli_tuning or env_tuning
    else:
        cost_tuning_cfg = {}
        cost_tuning_enabled = _to_bool(raw_tuning) or cli_tuning or env_tuning

    def _parse_finite_float(val: Any, name: str, default: float) -> float:
        if val is None or val == "":
            return default
        try:
            f = float(val)
        except (TypeError, ValueError) as e:
            raise GrailError(f"Invalid float for {name}={val!r}", exit_code=2, reason="invalid_config") from e
        if not math.isfinite(f):
            raise GrailError(f"Non-finite float for {name}={val!r}", exit_code=2, reason="invalid_config")
        return f

    # Lease polling is opt-in (experimental: shortens stale reads from ~25 s to ~7 s).
    # Default 0 keeps the watchdog lifecycle identical to the pre-lease behavior.
    cli_fp = getattr(args, "fencing_poll_secs", None)
    raw_fp = ds.get("fencing_poll_secs", raw.get("fencing_poll_secs", 0.0))
    env_fp = _env_float("GRAIL_FENCING_POLL_SECS", None)
    fp_val = _parse_finite_float(cli_fp if cli_fp is not None else (env_fp if env_fp is not None else raw_fp), "fencing_poll_secs", 0.0)
    fencing_poll_secs = 0.0 if fp_val <= 0.0 else max(0.5, min(60.0, fp_val))

    cli_lt = getattr(args, "lease_ttl_secs", None)
    raw_lt = ds.get("lease_ttl_secs", raw.get("lease_ttl_secs", 30.0))
    env_lt = _env_float("GRAIL_LEASE_TTL_SECS", None)
    lt_val = _parse_finite_float(cli_lt if cli_lt is not None else (env_lt if env_lt is not None else raw_lt), "lease_ttl_secs", 30.0)
    if lt_val <= 0.0:
        lease_ttl_secs = 0.0
    else:
        min_ttl = max(2.0, fencing_poll_secs * 2.0) if fencing_poll_secs > 0.0 else 2.0
        lease_ttl_secs = max(min_ttl, min(300.0, lt_val))

    # Optional takeover hook (off by default): command/script run on OLD host upon fencing
    cli_hook = getattr(args, "takeover_hook", None)
    env_hook = os.environ.get("GRAIL_TAKEOVER_HOOK")
    raw_hook = ds.get("takeover_hook", raw.get("takeover_hook", None))
    if cli_hook is not None:
        takeover_hook = cli_hook
    elif env_hook is not None:
        takeover_hook = env_hook
    else:
        takeover_hook = raw_hook
    if isinstance(takeover_hook, str):
        takeover_hook = takeover_hook.strip() or None
    elif isinstance(takeover_hook, list):
        takeover_hook = [str(x) for x in takeover_hook] if takeover_hook else None
    elif takeover_hook is not None:
        raise GrailError(f"Invalid takeover_hook type: {type(takeover_hook).__name__}", exit_code=2, reason="invalid_config")

    cli_ht = getattr(args, "takeover_hook_timeout_secs", None)
    raw_ht = ds.get("takeover_hook_timeout_secs", raw.get("takeover_hook_timeout_secs", 15.0))
    env_ht = _env_float("GRAIL_TAKEOVER_HOOK_TIMEOUT_SECS", None)
    ht_val = _parse_finite_float(cli_ht if cli_ht is not None else (env_ht if env_ht is not None else raw_ht), "takeover_hook_timeout_secs", 15.0)
    takeover_hook_timeout_secs = max(1.0, min(120.0, ht_val))

    cfg = {
        "schema_version": raw.get("schema_version", 1),
        "sync_profile": sync_profile,
        "host_id": host_id,
        "registry_dir": os.path.abspath(registry_dir),
        "runtime_dir": os.path.abspath(runtime_dir),
        "mount_root": os.path.abspath(mount_root),
        "zerofs_bin": zerofs_bin,
        "bot_ws_bin": bot_ws_bin,
        "pp_bin": pp_bin,
        "pp_vault": pp_vault,
        "pp_item": pp_item,
        "pp_ak_field": pp_ak_field,
        "pp_sk_field": pp_sk_field,
        "s3_url": s3_url,
        "s3_endpoint": endpoint,
        "bucket": bucket,
        "prefix": prefix.strip("/"),
        "region": region,
        "allow_http": "true" if allow_http else "false",
        "access_key": ak,
        "secret_key": sk,
        "password": pw,
        "master_key": master_key,
        "bundle": bundle_raw,
        "guard_mode": req_guard,
        "flush_secs": resolved_flush_secs,
        "reclaim_dead_pct": int(reclaim_dead_pct) if reclaim_dead_pct is not None else None,
        "max_concurrent_repacks": int(max_repacks) if max_repacks is not None else None,
        "max_concurrent_compactions": int(max_compactions) if max_compactions is not None else None,
        "cost_tuning_enabled": cost_tuning_enabled,
        "cost_tuning": cost_tuning_cfg,
        "fencing_poll_secs": fencing_poll_secs,
        "lease_ttl_secs": lease_ttl_secs,
        "takeover_hook": takeover_hook,
        "takeover_hook_timeout_secs": takeover_hook_timeout_secs,
        "ignore_fsync": sync_profile == "mirror",
        "warm_metadata": (os.environ.get("GRAIL_WARM_METADATA") or str(ds.get("warm_metadata", raw.get("warm_metadata", "off")))).strip().lower(),
        "idle_unmount_secs": int(idle_unmount_secs),
        "mem_gb": float(ds.get("mem_gb", raw.get("mem_gb", 0.25))),
        "disk_gb": float(ds.get("disk_gb", raw.get("disk_gb", 1.0))),
        "admission": {
            "mem_floor_mib": _env_int("GRAIL_MEM_FLOOR_MIB", int(adm.get("mem_floor_mib", 4096))),
            "safety_reserve_mib": _env_int("GRAIL_SAFETY_RESERVE_MIB", int(adm.get("safety_reserve_mib", 1024))),
            "per_mount_peak_mib": _env_int("GRAIL_PER_MOUNT_PEAK_MIB", int(adm.get("per_mount_peak_mib", 600))),
            "max_mounts": _env_int("GRAIL_MAX_MOUNTS", int(adm.get("max_mounts", 10))),
        },
        "budget": {
            "class_a_warn": _env_int("GRAIL_R2_CLASS_A_WARN", int(bud.get("class_a_warn", r2_usage.DEFAULT_CLASS_A_WARN))),
            "class_a_hard_limit": _env_int("GRAIL_R2_CLASS_A_HARD_LIMIT", int(bud.get("class_a_hard_limit", r2_usage.DEFAULT_CLASS_A_HARD_LIMIT))),
            "per_volume_class_a_hard_limit": _env_int("GRAIL_R2_PER_VOLUME_HARD_LIMIT", bud.get("per_volume_class_a_hard_limit")),
        },
        "sqlite_lane": {
            "enabled": _resolve_sqlite_enabled(args, raw, ds),
            "interval_secs": _resolve_sqlite_interval(raw, ds),
            "keep_previous": _resolve_sqlite_keep_previous(args, raw, ds),
            "auto_gc": _resolve_sqlite_auto_gc(args, raw, ds),
            "checkpoint_frames": _env_int(
                "GRAIL_SQLITE_LANE_CHECKPOINT_FRAMES",
                int((raw.get("sqlite_lane") if isinstance(raw.get("sqlite_lane"), dict) else {}).get("checkpoint_frames", 1000) or 1000),
            ) or 1000,
        },
        "raw_datasets": raw.get("datasets") or [],
        # Mixed fleets: a dataset entry may declare its own backend and zfs overrides.
        # Precedence: --backend > datasets[].backend > GRAIL_BACKEND > top-level backend > s3_zerofs.
        # Fleets whose dataset entries carry no "backend" key resolve exactly as before.
        "backend": (
            getattr(args, "backend", None)
            or (ds.get("backend") if isinstance(ds, dict) else None)
            or os.environ.get("GRAIL_BACKEND")
            or raw.get("backend")
            or "s3_zerofs"
        ),
        "zfs": _merged_zfs_cfg(raw, ds),
    }
    cfg["ks_backend_guard"] = _ks_guard_enabled(os.environ.get("GRAIL_KS_BACKEND_GUARD", raw.get("ks_backend_guard")))
    if cfg["backend"] not in ("s3_zerofs", "zfs"):
        raise GrailError(
            f"Unsupported backend {cfg['backend']!r}; expected 's3_zerofs' or 'zfs'",
            exit_code=2,
            reason="invalid_config",
        )
    if getattr(args, "cmd", None) not in ("status", "flush", "unmount"):
        import rpo_policy
        cfg["rpo"] = rpo_policy.resolve_rpo_config(raw, ds)
    cfg["_monitor_config"] = _monitor_config(raw, r2_file, r2, ds, ds_id)
    return cfg, ds


def _merged_zfs_cfg(raw: Dict[str, Any], ds: Any) -> Dict[str, Any]:
    """Top-level zfs section with a per-dataset zfs section (if any) layered on top."""
    base = dict(raw.get("zfs")) if isinstance(raw.get("zfs"), dict) else {}
    if isinstance(ds, dict) and isinstance(ds.get("zfs"), dict):
        base.update(ds["zfs"])
    return base


def _maybe_reexec_via_pp(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> None:
    """If secrets are not in env and --env-file or credential_ref/password_ref/r2-config exist, resolve via pp run --env-file."""
    if cfg.get("backend") == "zfs" or args.cmd in ("unmount", "provision-password", "cadence") or os.environ.get("GRAIL_PP_RESOLVED") == "1":
        return
    need_ak_sk = not (cfg["access_key"] and cfg["secret_key"])
    need_pw = (args.cmd in ("preflight", "promote", "reconcile", "sqlite-lane")) and not cfg["password"]
    need_mk = (args.cmd == "history") and not cfg["master_key"]
    if not (need_ak_sk or need_pw or need_mk):
        return

    env_file_arg = getattr(args, "env_file", None)
    cred_ref = ds.get("credential_ref")
    if not cred_ref and need_ak_sk and cfg.get("pp_item"):
        cred_ref = f"pass://{cfg['pp_vault']}/{cfg['pp_item']}"
    pw_ref = ds.get("password_ref")
    bundle_ref = ds.get("bundle_ref") or cfg.get("pp_bundle_ref")
    mk_ref = ds.get("master_key_ref")

    if not (env_file_arg or bundle_ref or (need_ak_sk and cred_ref) or (need_pw and (pw_ref or mk_ref))):
        return
    pp_bin = cfg.get("pp_bin")
    if not pp_bin or not os.path.exists(pp_bin):
        return

    tmp_env = None
    try:
        if env_file_arg:
            target_env = env_file_arg
        else:
            lib.ensure_runtime_dir(cfg["runtime_dir"])
            fd, tmp_env = tempfile.mkstemp(prefix="grail-pp-", suffix=".env", dir=cfg["runtime_dir"])
            lines: List[str] = []
            if bundle_ref and (need_ak_sk or need_pw):
                lines.append(f"GRAIL_BUNDLE={bundle_ref}")
            else:
                if need_ak_sk and cred_ref:
                    base = cred_ref.rstrip("/")
                    lines.append(f"AWS_ACCESS_KEY_ID={base}/{cfg['pp_ak_field']}")
                    lines.append(f"AWS_SECRET_ACCESS_KEY={base}/{cfg['pp_sk_field']}")
                if need_pw and pw_ref:
                    lines.append(f"ZEROFS_PASSWORD={pw_ref}")
                elif need_pw and mk_ref:
                    lines.append(f"GRAIL_MASTER_KEY={mk_ref}")
            if not lines:
                os.close(fd)
                return
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
            os.chmod(tmp_env, 0o600)
            target_env = tmp_env

        child_env = os.environ.copy()
        child_env["GRAIL_PP_RESOLVED"] = "1"
        child_env.setdefault("GROK_BOT_NAME", "Keelstate")
        cmd = [pp_bin, "run", "--env-file", target_env, "--", sys.executable, "-S", os.path.abspath(__file__)] + sys.argv[1:]
        r = subprocess.run(cmd, env=child_env)
        sys.exit(r.returncode)
    finally:
        if tmp_env and os.path.exists(tmp_env):
            try:
                os.unlink(tmp_env)
            except OSError:
                pass


def _dataset_client(cfg, dataset_id, *, allow_ring_repair=False):
    if not cfg["s3_endpoint"] or not cfg["bucket"]:
        raise GrailError("Missing R2 endpoint or bucket in config/env", exit_code=2, reason="invalid_config")
    if not cfg["access_key"] or not cfg["secret_key"]:
        raise GrailError("Missing S3/R2 access_key or secret_key", exit_code=3, reason="missing_credentials")
    return s3_epoch.S3Client(
        endpoint=cfg["s3_endpoint"],
        bucket=cfg["bucket"],
        access_key=cfg["access_key"],
        secret_key=cfg["secret_key"],
        region=cfg["region"],
        timeout=20.0,
        usage_registry_dir=cfg["registry_dir"],
        usage_dataset=dataset_id,
        write_binding=lib.WorkspaceBinding(cfg, dataset_id),
        allow_ring_repair=allow_ring_repair,
    )


def _make_epoch_store(cfg, dataset_id, *, allow_ring_repair=False):
    client = _dataset_client(cfg, dataset_id, allow_ring_repair=allow_ring_repair)
    return s3_epoch.EpochStore(client, base_prefix=cfg["prefix"])


def _validate_dataset_id(dataset_id: str) -> str:
    try:
        return s3_epoch.EpochStore._validate_segment(dataset_id, "dataset")
    except s3_epoch.S3ConfigError as e:
        raise GrailError(str(e), exit_code=2, reason="invalid_dataset_id") from e


def _state_path(cfg: Dict[str, Any], dataset_id: str) -> str:
    ds = _validate_dataset_id(dataset_id)
    return os.path.join(cfg["registry_dir"], "workspaces", ds, "state.json")


def _count_active_mounts(cfg: Dict[str, Any], exclude_dataset: Optional[str] = None) -> int:
    wroot = os.path.join(cfg["registry_dir"], "workspaces")
    if not os.path.isdir(wroot):
        return 0
    active = 0
    for name in os.listdir(wroot):
        if exclude_dataset and name == exclude_dataset:
            continue
        st = lib.read_json_safe(os.path.join(wroot, name, "state.json"))
        if not st:
            continue
        if lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")) and lib.is_fuse_mounted(
            st.get("mnt", ""), expected_mount_id=st.get("mount_id")
        ):
            active += 1
    return active


# Planning estimate of Class A requests per parallel restart.
PARALLEL_RESTART_CLASS_A = 300

_reconcile_parallel = threading.local()


class _ParallelAdmission:
    """Reserve mount slots and memory for parallel restarts until each worker finishes."""
    def __init__(self):
        self.cond = threading.Condition()
        self.pending: Dict[str, Dict[str, Any]] = {}

    def check(self, cfg, dataset_id):
        with self.cond:
            while True:
                extra = 0
                memory = 0
                for other, other_cfg in self.pending.items():
                    if other == dataset_id:
                        continue
                    st = lib.read_json_safe(_state_path(other_cfg, other))
                    active = bool(st and lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
                                  and lib.is_fuse_mounted(st.get("mnt", ""), expected_mount_id=st.get("mount_id")))
                    if not active:
                        extra += 1
                        memory += max(1, int(other_cfg["admission"]["per_mount_peak_mib"]))
                others = [other for other in self.pending if other != dataset_id]
                try:
                    result = _admission_and_budget(cfg, dataset_id, extra, memory)
                    # The planning estimate (300 Class A per restart) is re-checked
                    # at admission: requests of restarts still in flight are not yet
                    # all recorded, and other activity may have used the budget since
                    # planning. While another parallel restart is in flight, wait for
                    # it to finish instead of starting one more concurrently.
                    if others and self._class_a_headroom_short(cfg, dataset_id, others):
                        self.cond.wait(timeout=0.25)
                        continue
                except GrailError:
                    if others:
                        self.cond.wait(timeout=0.25)
                        continue
                    raise
                self.pending[dataset_id] = cfg
                return result

    @staticmethod
    def _class_a_headroom_short(cfg, dataset_id, others) -> bool:
        bud = cfg["budget"]
        ust = r2_usage.get_month_usage(
            cfg["registry_dir"],
            warn_threshold=int(bud["class_a_warn"]),
            hard_limit=int(bud["class_a_hard_limit"]),
            per_volume_hard_limit=bud.get("per_volume_class_a_hard_limit"),
        )
        limit = int(bud["class_a_hard_limit"])
        if limit > 0 and int(ust["total"]["class_a"]) + PARALLEL_RESTART_CLASS_A * (len(others) + 1) >= limit:
            return True
        volume_limit = int(bud.get("per_volume_class_a_hard_limit") or 0)
        if volume_limit > 0:
            # Every restart that would run concurrently must still have its
            # per-volume headroom, including ones admitted earlier.
            volumes = ust.get("by_volume") or {}
            for dsid in [dataset_id, *others]:
                used = int((volumes.get(dsid) or {}).get("class_a", 0))
                if used + PARALLEL_RESTART_CLASS_A >= volume_limit:
                    return True
        return False

    def release(self, dataset_id):
        with self.cond:
            self.pending.pop(dataset_id, None)
            self.cond.notify_all()


def _check_admission_and_budget(cfg: Dict[str, Any], dataset_id: str) -> Dict[str, Any]:
    admission = getattr(_reconcile_parallel, "admission", None)
    if admission is not None:
        return admission.check(cfg, dataset_id)
    return _admission_and_budget(cfg, dataset_id)


def _admission_and_budget(cfg: Dict[str, Any], dataset_id: str, reserved: int = 0, reserved_mib: int = 0) -> Dict[str, Any]:
    """Enforce concurrent mount cap, MemAvailable floor, and R2 Class A monthly hard limit. Raises GrailError(7)."""
    bud = cfg["budget"]
    ust = r2_usage.get_month_usage(
        cfg["registry_dir"],
        dataset=dataset_id,
        warn_threshold=int(bud["class_a_warn"]),
        hard_limit=int(bud["class_a_hard_limit"]),
        per_volume_hard_limit=bud.get("per_volume_class_a_hard_limit"),
    )
    if ust["budget_state"] == "hard_limit":
        raise GrailError(
            f"R2 Class A monthly hard limit reached (total={ust['total']['class_a']}, limit={ust['hard_limit']})",
            exit_code=7,
            reason="r2_class_a_hard_limit",
            extra={"r2_usage": ust},
        )

    adm = cfg["admission"]
    active = _count_active_mounts(cfg, exclude_dataset=dataset_id) + reserved
    mem_avail = lib.read_mem_available_mib() - reserved_mib
    floor_mib = int(adm["mem_floor_mib"])
    reserve_mib = int(adm["safety_reserve_mib"])
    peak_mib = max(1, int(adm["per_mount_peak_mib"]))
    max_mounts = int(adm["max_mounts"])

    dynamic_cap = max(0, int((mem_avail - floor_mib - reserve_mib) // peak_mib))
    effective_cap = min(max_mounts, dynamic_cap) if dynamic_cap > 0 else 0

    if active >= max_mounts:
        raise GrailError(
            f"Admission refused: active mounts ({active}) reached max_mounts ({max_mounts})",
            exit_code=7,
            reason="max_mounts_reached",
            extra={"active_mounts": active, "max_mounts": max_mounts, "mem_available_mib": mem_avail},
        )
    if mem_avail < (floor_mib + peak_mib) or (active + 1) > max(1, effective_cap) and mem_avail < (floor_mib + reserve_mib + peak_mib):
        raise GrailError(
            f"Admission refused: MemAvailable {mem_avail} MiB below floor+reserve+peak ({floor_mib}+{reserve_mib}+{peak_mib} MiB)",
            exit_code=7,
            reason="mem_floor_reached",
            extra={"active_mounts": active, "mem_available_mib": mem_avail, "effective_cap": effective_cap},
        )
    import rpo_policy
    cadence_prio = rpo_policy.compute_effective_cadence(
        int(ust["total"]["class_a"]),
        int(ust["total"]["class_b"]),
        cfg["rpo"],
        is_priority=True,
    )
    return {
        "active_mounts": active,
        "effective_cap": effective_cap,
        "mem_available_mib": mem_avail,
        "r2_usage": ust,
        "cadence": cadence_prio,
    }


def _spawn_watchdog(bot_ws_bin: str, spath: str, wd_log: str,
                    startup_sweep_month: Optional[str] = None) -> Tuple[int, Optional[int]]:
    cmd = [sys.executable, bot_ws_bin, "_watchdog", spath]
    if startup_sweep_month:
        cmd.extend(["--startup-sweep-month", startup_sweep_month])
    with open(wd_log, "a") as wlog:
        wp = subprocess.Popen(
            cmd,
            stdout=wlog,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            env=lib.sanitized_child_env(),
            start_new_session=True,
        )
    return wp.pid, lib.read_proc_starttime(wp.pid)


def _compat_marker_path(registry_dir: str, endpoint: str, bucket: str) -> str:
    h = hashlib.sha256(f"{endpoint.rstrip('/')}|{bucket}".encode("utf-8")).hexdigest()[:16]
    return os.path.join(registry_dir, f"compat_verified_{h}.json")


def _ensure_compat_verified(cfg: Dict[str, Any], store: Optional[s3_epoch.EpochStore]) -> bool:
    """Orchestrator gate for ZEROFS_SKIP_COMPAT_CHECK=1: require a verified CAS probe for (endpoint, bucket) within 7d."""
    if store is None or not cfg.get("s3_endpoint") or not cfg.get("bucket"):
        return False
    mpath = _compat_marker_path(cfg["registry_dir"], cfg["s3_endpoint"], cfg["bucket"])
    rec = lib.read_json_safe(mpath)
    now = time.time()
    if (
        isinstance(rec, dict)
        and rec.get("ok") is True
        and rec.get("endpoint") == cfg["s3_endpoint"].rstrip("/")
        and rec.get("bucket") == cfg["bucket"]
        and 0 <= (now - float(rec.get("ts", 0) or 0)) < 7 * 86400
    ):
        return True
    try:
        probe = store.verify_cas_support()
    except s3_epoch.S3EpochError as e:
        raise GrailError(f"Bucket CAS compatibility verification failed: {e}", exit_code=3, reason="cas_probe_failed") from e
    probe["ts"] = now
    lib.write_json_atomic(mpath, probe)
    return True


def _build_zerofs_cost_env(cfg: Dict[str, Any], store: Optional[s3_epoch.EpochStore]) -> Dict[str, str]:
    if not cfg.get("cost_tuning_enabled"):
        return {}
    t = cfg.get("cost_tuning") or {}
    env: Dict[str, str] = {}
    if t.get("orphan_sweep_single_list", True):
        env["ZEROFS_ORPHAN_SWEEP_SINGLE_LIST"] = "1"
    env["ZEROFS_ORPHAN_SWEEP_INTERVAL_SECS"] = str(int(t.get("orphan_sweep_interval_secs", 604800)))
    env["ZEROFS_SLATEDB_GC_INTERVAL_SECS"] = str(int(t.get("slatedb_gc_interval_secs", 21600)))
    if t.get("defer_startup_reclaim", False):
        env["ZEROFS_DEFER_STARTUP_RECLAIM"] = "1"
    env["ZEROFS_MANIFEST_POLL_SECS"] = str(int(t.get("manifest_poll_secs", 30)))
    env["ZEROFS_COMPACTOR_POLL_SECS"] = str(int(t.get("compactor_poll_secs", 30)))
    if t.get("skip_compat_check", True):
        if _ensure_compat_verified(cfg, store):
            env["ZEROFS_SKIP_COMPAT_CHECK"] = "1"
    return env


def _mount_paths(cfg, dataset_id, guard_mode):
    rdir = lib.ensure_runtime_dir(cfg["runtime_dir"], dataset_id)
    public = os.path.join(cfg["mount_root"], dataset_id)
    actual = os.path.join(rdir, "mnt") if guard_mode == "rootless" else public
    token = secrets.token_hex(4)
    return rdir, public, actual, token, os.path.join(rdir, f"c-{token}.toml")


def _needs_spawn_check(delay_s, had_local_predecessor, cas_started):
    # Measure from before PUT so a stalled response cannot look fresh.
    return not (delay_s <= 0 and not had_local_predecessor and cas_started is not None
                and 0 <= time.monotonic() - cas_started < 0.100)


def _mount_internal(
    cfg: Dict[str, Any],
    dataset_id: str,
    guard_mode: str,
    epoch: int,
    generation: int,
    store: Optional[s3_epoch.EpochStore] = None,
    handover: bool = True,
    spawn_tracker: Optional[Dict[str, bool]] = None,
    used_ro_pw_check: bool = False,
    had_local_predecessor: bool = True,
    cas_started: Optional[float] = None,
    prepared_paths: Optional[Tuple[str, str, str, str, str]] = None,
    pre_spawn_hook: Optional[Any] = None,
) -> Dict[str, Any]:
    """Mount under workspace_lock. Recheck stalled promoters and always verify after spawn."""
    t0 = time.monotonic()
    sdir = cfg["registry_dir"]
    rdir, public_mnt, actual_mnt, inst_tok, cfg_path = prepared_paths or _mount_paths(cfg, dataset_id, guard_mode)
    wdir = os.path.join(sdir, "workspaces", dataset_id)
    os.makedirs(wdir, exist_ok=True)
    spath = _state_path(cfg, dataset_id)

    binding = lib.WorkspaceBinding(cfg, dataset_id)
    binding.check()

    # Clean up any previous local instance for this dataset before fresh mount
    prev = lib.read_json_safe(spath)
    if prev:
        prev_cpath = prev.get("cfg_path", "")
        _prev_flush_failed = None
        _prev_deposed = False
        replaced = getattr(store, "last_replaced_rec", None)
        if isinstance(replaced, dict):
            previous_epoch = prev.get("pre_promote_epoch", prev.get("epoch"))
            previous_host = prev.get("host_id") or cfg["host_id"]
            try:
                _prev_deposed = not (
                    (replaced.get("owner") == previous_host
                     and int(replaced.get("epoch", -1)) == int(previous_epoch if previous_epoch is not None else -2))
                    or lib.promotion_predecessor(spath, prev, replaced)
                )
            except (TypeError, ValueError):
                _prev_deposed = False
        if (
            not _prev_deposed
            and prev_cpath
            and os.path.exists(prev_cpath)
            and lib.pid_matches(prev.get("srv_pid"), prev.get("srv_starttime"))
            and not lib.check_fenced_in_log(prev.get("srv_log", ""))
        ):
            binding.check_runtime(prev_cpath, sock_9p=prev.get("sock_9p"))
            try:
                lib.zerofs_flush(cfg["zerofs_bin"], prev_cpath, binding=binding, timeout=10.0)
            except Exception as _fe:
                _prev_flush_failed = _fe
        if (
            _prev_flush_failed is not None
            and not _prev_deposed
            and lib.pid_matches(prev.get("srv_pid"), prev.get("srv_starttime"))
            and not lib.check_fenced_in_log(prev.get("srv_log", ""))
        ):
            # Do not tear down a live predecessor whose flush failed (e.g. R2 outage): keep its dirty data.
            # If this local instance was already deposed before our CAS, do not abort the promote to preserve it.
            raise GrailError(
                f"Previous local instance flush failed; keeping it alive to preserve data: {_prev_flush_failed}",
                exit_code=5,
                reason="handover_flush_failed",
            )
        lib.stop_local_instance(prev, deposed=_prev_deposed, lazy=False)

        if prev.get("target_epoch") == epoch:
            # Publish the new epoch only after dropping all old process and mount IDs.
            _retire_instance(prev)
            prev.update(epoch=epoch, generation=generation)
            lib.write_json_atomic(spath, prev)

    sudo_mount = (guard_mode == "sudo")
    if guard_mode == "sudo":
        if not _sudo_nopass_available():
            raise GrailError("guard_mode=sudo requires passwordless sudo", exit_code=3, reason="sudo_unavailable")
        lib.ensure_guarded_mountpoint_sudo(public_mnt)
    elif guard_mode == "rootless":
        lib.ensure_guarded_mountpoint_rootless(public_mnt, actual_mnt)
    else:
        os.makedirs(public_mnt, exist_ok=True)

    cache_dir = os.path.join(rdir, f"cache-e{epoch}-{int(time.time()*1000)}-{os.getpid()}") if handover else os.path.join(rdir, "cache")
    if os.path.exists(cache_dir) and handover:
        shutil.rmtree(cache_dir, ignore_errors=True)
    os.makedirs(cache_dir, exist_ok=True)

    sock_9p = os.path.join(rdir, f"9-{inst_tok}.sock")
    sock_rpc = os.path.join(rdir, f"r-{inst_tok}.sock")
    srv_log = os.path.join(wdir, "srv.log")
    mnt_log = os.path.join(wdir, "mnt.log")
    wd_log = os.path.join(wdir, "watchdog.log")
    s3_url = lib.workspace_s3_url(cfg, dataset_id)

    for lp in (srv_log, mnt_log):
        if os.path.exists(lp):
            try:
                os.unlink(lp)
            except OSError:
                pass

    lib.write_zerofs_toml(
        cfg_path=cfg_path,
        cfg=cfg,
        s3_url=s3_url,
        cache_dir=cache_dir,
        sock_9p=sock_9p,
        sock_rpc=sock_rpc,
        flush_secs=cfg["flush_secs"],
        mem_gb=cfg["mem_gb"],
        disk_gb=cfg["disk_gb"],
        reclaim_dead_pct=cfg.get("reclaim_dead_pct"),
        max_concurrent_repacks=cfg.get("max_concurrent_repacks"),
        max_concurrent_compactions=cfg.get("max_concurrent_compactions"),
        password_override=cfg["password"],
        ignore_fsync=(cfg.get("sync_profile", "default") == "mirror"),
        warm_metadata=str(cfg.get("warm_metadata", "off")),
    )
    _compat_link = os.path.join(rdir, "zerofs.toml")
    if not (os.path.lexists(_compat_link) and not os.path.islink(_compat_link)):
        _tmp_link = os.path.join(rdir, f".zerofs.toml.{inst_tok}")
        try:
            os.symlink(os.path.basename(cfg_path), _tmp_link)
            os.replace(_tmp_link, _compat_link)
        except OSError:
            try:
                os.unlink(_tmp_link)
            except OSError:
                pass

    # Optional test hook to simulate a slow promoter stalling before spawning ZeroFS
    delay_s = float(os.environ.get("GRAIL_TEST_DELAY_BEFORE_SPAWN_SECS", "0") or "0")
    if delay_s > 0:
        time.sleep(delay_s)

    def _on_srv_started(pid: int, st_time: Optional[int]) -> None:
        if spawn_tracker is not None:
            spawn_tracker["srv_started"] = True
        cur_st = lib.read_json_safe(spath) or {}
        cur_st.update({
            "workspace": dataset_id,
            "host_id": cfg["host_id"],
            "epoch": epoch,
            "generation": generation,
            "mnt": actual_mnt,
            "public_mnt": public_mnt,
            "guard_mode": guard_mode,
            "sudo_mount": sudo_mount,
            "cfg_path": cfg_path,
            "srv_pid": pid,
            "srv_starttime": st_time,
            "srv_log": srv_log,
            "mnt_log": mnt_log,
            "wd_log": wd_log,
            "sock_9p": sock_9p,
            "sock_rpc": sock_rpc,
            "zerofs_bin": cfg["zerofs_bin"],
            "runtime_dir": rdir,
            "state_dir": sdir,
            "s3_endpoint": cfg.get("s3_endpoint"),
            "s3_bucket": cfg.get("bucket"),
            "s3_prefix": cfg.get("prefix", ""),
            "fencing_poll_secs": cfg["fencing_poll_secs"],
            "status": "promoting",
            "desired_mounted": True,
            "promoting_pid": os.getpid(),
            "promoting_starttime": lib.read_proc_starttime(os.getpid()),
        })
        lib.write_json_atomic(spath, cur_st)

    zerofs_extra_env = _build_zerofs_cost_env(cfg, store)
    # Stock Linux ZeroFS uses prefixed jemalloc. Return idle pages from
    # startup and short write bursts sooner, respecting operator settings.
    if sys.platform == "linux" and "_RJEM_MALLOC_CONF" not in os.environ:
        zerofs_extra_env["_RJEM_MALLOC_CONF"] = "dirty_decay_ms:100"
    if pre_spawn_hook is not None:
        pre_spawn_hook()
    # Pre-spawn ownership re-check: if a newer owner promoted while we stalled, abort BEFORE spawning ZeroFS!
    if store is not None and _needs_spawn_check(delay_s, had_local_predecessor, cas_started):
        cur_pre, _ = store.get_owner(dataset_id)
        if not cur_pre or cur_pre.get("owner") != cfg["host_id"] or int(cur_pre.get("epoch", 0)) != epoch:
            if os.path.exists(cfg_path):
                try:
                    os.unlink(cfg_path)
                except OSError:
                    pass
            raise GrailError(
                f"Slow promoter aborted before ZeroFS spawn: S3 owner={cur_pre.get('owner') if cur_pre else None} "
                f"epoch={cur_pre.get('epoch') if cur_pre else None}, expected host={cfg['host_id']} epoch={epoch}",
                exit_code=4,
                reason="fenced_before_spawn",
            )

    try:
        srv_pid, mnt_pid = lib.start_zerofs_pair(
            binding=binding,
            zerofs_bin=cfg["zerofs_bin"],
            cfg_path=cfg_path,
            sock_9p=sock_9p,
            sock_rpc=sock_rpc,
            mnt=actual_mnt,
            srv_log=srv_log,
            mnt_log=mnt_log,
            access="all" if sudo_mount else "owner",
            writeback=True,
            sudo_mount=sudo_mount,
            on_srv_started=_on_srv_started,
            extra_env=zerofs_extra_env,
        )
    except (lib.RetirementUnconfirmed, lib.StorageBindingError, lib.LockTimeout):
        raise
    except lib.InvalidPasswordError as e:
        if os.path.exists(cfg_path):
            try: os.unlink(cfg_path)
            except OSError: pass
        raise GrailError(str(e), exit_code=3, reason="invalid_password") from e
    except Exception as e:
        if os.path.exists(cfg_path):
            try: os.unlink(cfg_path)
            except OSError: pass
        raise GrailError(str(e), exit_code=6, reason="mount_failed", extra=_transient_extra(e)) from e

    started = {
        "srv_pid": srv_pid, "srv_starttime": lib.read_proc_starttime(srv_pid),
        "mnt_pid": mnt_pid, "mnt_starttime": lib.read_proc_starttime(mnt_pid),
        "sudo_mount": sudo_mount,
    }
    # Post-spawn ownership re-check: if a newer owner promoted during startup, tear down immediately WITHOUT flushing!
    if store is not None:
        post_err = None
        try:
            cur_post, _ = store.get_owner(dataset_id)
        except s3_epoch.S3EpochError as e:
            cur_post = None
            post_err = e
        _post_parsed = lib.parse_valid_owner_record(cur_post)
        _post_mismatch = (
            cur_post is not None
            and (_post_parsed is None or _post_parsed[0] != cfg["host_id"] or _post_parsed[1] != int(epoch))
        )
        if post_err is None and cur_post is None:
            _post_mismatch = True
        if post_err is not None or _post_mismatch:
            _minfo_err = lib.get_mount_info(actual_mnt)
            _ours_mnt = bool(
                _minfo_err
                and sock_9p
                and os.path.basename(sock_9p) in str(_minfo_err.get("source", ""))
            )
            if _ours_mnt:
                started.update(mnt=actual_mnt, mount_id=_minfo_err.get("mount_id"))
            lib.stop_local_instance(started, deposed=_post_mismatch, lazy=True)
            if os.path.exists(cfg_path):
                try: os.unlink(cfg_path)
                except OSError: pass
            if post_err is not None:
                raise GrailError(
                    f"Post-start ownership verification failed (fail-closed): {post_err}",
                    exit_code=post_err.exit_code,
                    reason="owner_check_failed",
                ) from post_err
            raise GrailError(
                "Fenced during ZeroFS startup: S3 owner={} epoch={}".format(
                    (cur_post or {}).get("owner", "<missing>"), (cur_post or {}).get("epoch", "<missing>")
                ),
                exit_code=4,
                reason="fenced_during_promote",
            )

    minfo = lib.get_mount_info(actual_mnt)
    if minfo and sock_9p and os.path.basename(sock_9p) not in str(minfo.get("source", "")):
        # The mountpoint is served by another instance's 9p socket (same-host predecessor still mounted).
        # Do not adopt it and do not unmount it; stop only our own processes.
        lib.stop_local_instance(started, deposed=False, lazy=True)
        raise GrailError(
            f"Mountpoint {actual_mnt} is served by another instance ({minfo.get('source')}), not {os.path.basename(sock_9p)}",
            exit_code=6,
            reason="mount_source_mismatch",
        )
    if not minfo or not (minfo["fstype"].lower().startswith("fuse") or "zerofs" in minfo["fstype"].lower()):
        lib.stop_local_instance(started, deposed=False, lazy=True)
        raise GrailError(f"Mount verification failed on {actual_mnt}", exit_code=6, reason="mount_verify_failed")

    mount_id = minfo["mount_id"]
    srv_st = started["srv_starttime"]
    mnt_st = started["mnt_starttime"]
    binding.check_runtime(cfg_path, sock_9p=sock_9p)
    # Ensure user-owned data/ subdir inside the volume (rootless symlink target + clean git ownership)
    data_dir = os.path.join(actual_mnt, "data")
    os.makedirs(data_dir, exist_ok=True)

    bud = cfg["budget"]

    state = {
        "workspace": dataset_id,
        "host_id": cfg["host_id"],
        "epoch": epoch,
        "generation": generation,
        "mnt": actual_mnt,
        "public_mnt": public_mnt,
        "data_path": public_mnt if guard_mode == "rootless" else data_dir,
        "guard_mode": guard_mode,
        "sudo_mount": sudo_mount,
        "mount_id": mount_id,
        "s3_url": s3_url,
        "state_dir": sdir,
        "runtime_dir": rdir,
        "cache_dir": cache_dir,
        "cfg_path": cfg_path,
        "zerofs_bin": cfg["zerofs_bin"],
        "sock_9p": sock_9p,
        "sock_rpc": sock_rpc,
        "runtime_file_inodes": {
            p: lib.file_dev_ino(p)
            for p in (sock_9p, sock_rpc, cfg_path)
        },
        "srv_log": srv_log,
        "mnt_log": mnt_log,
        "wd_log": wd_log,
        "srv_pid": srv_pid,
        "srv_starttime": srv_st,
        "mnt_pid": mnt_pid,
        "mnt_starttime": mnt_st,
        "watchdog_pid": None,
        "watchdog_starttime": None,
        "status": "mounted",
        "desired_mounted": True,
        "sync_profile": cfg.get("sync_profile", "default"),
        "ignore_fsync": cfg.get("sync_profile", "default") == "mirror",
        "flush_secs": cfg["flush_secs"],
        "idle_unmount_secs": cfg["idle_unmount_secs"],
        "s3_bucket": cfg["bucket"],
        "s3_prefix": cfg["prefix"],
        "s3_endpoint": cfg["s3_endpoint"],
        "s3_region": cfg["region"],
        "fencing_poll_secs": cfg["fencing_poll_secs"],
        "lease_ttl_secs": cfg["lease_ttl_secs"],
        "takeover_hook": cfg["takeover_hook"],
        "takeover_hook_timeout_secs": cfg["takeover_hook_timeout_secs"],
        "mem_gb": cfg["mem_gb"],
        "disk_gb": cfg["disk_gb"],
        "budget_warn": int(bud["class_a_warn"]),
        "budget_hard_limit": int(bud["class_a_hard_limit"]),
        "budget_per_volume_limit": bud.get("per_volume_class_a_hard_limit"),
        "started_at": lib.now_iso(),
    }
    # Preserve only the public salt hint on subsequent mounts. The owner GET
    # above is authoritative. Never record a local password-check result.
    if store is not None and not used_ro_pw_check and lib.is_v2_password_verifier(cur_post.get("pw_verifier")):
        state["pw_salt"] = cur_post.get("pw_salt")
    # A cold mount replaces process identity, not the same owner's history.
    # Promotion clears stale evidence before publishing a new local epoch.
    if (prev and prev.get("host_id") == cfg["host_id"] and prev.get("epoch") == epoch
            and lib.matches_backend(prev, cfg)):
        for key in ("pitr_head_txg", "pitr_last_snapshot_ts"):
            if key in prev:
                state[key] = prev[key]
    lib.write_json_atomic(spath, state)

    _srv_head = ""
    if zerofs_extra_env.get("ZEROFS_SKIP_COMPAT_CHECK") == "1" and os.path.exists(srv_log):
        try:
            with open(srv_log, "r", errors="replace") as _sf:
                _srv_head = _sf.read(16384)
        except OSError:
            _srv_head = ""
    _compat_skipped = "Skipping storage compatibility probe (ZEROFS_SKIP_COMPAT_CHECK=1)" in _srv_head
    _single_list_active = (
        zerofs_extra_env.get("ZEROFS_ORPHAN_SWEEP_SINGLE_LIST") == "1"
        and _compat_skipped  # confirmed patched binary via srv.log marker (never undercounts stock binary!)
    )
    startup = r2_usage.record_startup_overhead(
        sdir,
        dataset_id,
        is_first_init=(epoch == 1),
        used_ro_pw_check=used_ro_pw_check,
        single_list_sweep=_single_list_active,
        skip_compat_check=_compat_skipped,
    )
    # A one-shot argument after successful booking. Reconciliation must never
    # grant a replacement watchdog another sweep on the same mount.
    sweep_month = startup["month"] if epoch == 1 and not _single_list_active else None
    if sweep_month:
        r2_usage.flush_ledger(sdir)
    wp_pid, wp_st = _spawn_watchdog(cfg["bot_ws_bin"], spath, wd_log, sweep_month)
    state["watchdog_pid"] = wp_pid
    state["watchdog_starttime"] = wp_st
    # A rename can persist before the replacement inode's data. Only a
    # volatile registry can safely skip syncing the entire replacement file.
    lib.write_json_atomic(spath, state, fsync_file=not lib.is_tmpfs(wdir), fsync_dir=False)

    return {
        "ok": True,
        "dataset": dataset_id,
        "host_id": cfg["host_id"],
        "epoch": epoch,
        "generation": generation,
        "mount_path": public_mnt,
        "actual_mnt": actual_mnt,
        "data_path": state["data_path"],
        "guard_mode": guard_mode,
        "mount_id": mount_id,
        "pid": srv_pid,
        "mnt_pid": mnt_pid,
        "watchdog_pid": wp_pid,
        "sync_profile": cfg.get("sync_profile", "default"),
        "ignore_fsync": cfg.get("sync_profile", "default") == "mirror",
        "flush_secs": cfg["flush_secs"],
        "time_to_ready_s": round(time.monotonic() - t0, 3),
    }


# ---------------- Commands ----------------

def _preflight_password_ok(cfg, dataset_id, owner):
    salt = owner.get("pw_salt")
    verifier = owner.get("pw_verifier")
    if not lib.is_v2_password_verifier(verifier) or not isinstance(salt, str) or not salt or ":" in salt:
        return True  # Leave unverifiable records to promote's read-only check.

    runtime_dir, password = cfg["runtime_dir"], cfg["password"]
    if lib.password_session_matches(runtime_dir, dataset_id, password, salt, verifier):
        return True
    if not lib.verify_password_verifier(dataset_id, password, salt, verifier):
        return False
    lib.save_password_session(runtime_dir, dataset_id, password, salt, verifier)
    return True


def cmd_preflight(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    dataset_id = args.dataset
    fuse_ok = os.path.exists("/dev/fuse") and (shutil.which("fusermount3") is not None)
    zerofs_ok = os.path.exists(cfg["zerofs_bin"]) and os.access(cfg["zerofs_bin"], os.X_OK)
    guard_mode = _resolve_guard_mode(cfg["guard_mode"])
    sudo_ok = _sudo_nopass_available()
    guard_ok = (sudo_ok if guard_mode == "sudo" else True)

    reg_ok = False
    try:
        lib.ensure_registry_dir(cfg["registry_dir"])
        lib.ensure_runtime_dir(cfg["runtime_dir"], dataset_id)
        reg_ok = os.access(cfg["registry_dir"], os.W_OK)
    except OSError:
        reg_ok = False

    auth_ok = bool(cfg["access_key"]) and bool(cfg["secret_key"]) and len(cfg["password"] or "") >= 8
    r2_ok = False
    r2_epoch = None
    r2_owner = None
    r2_err = None
    if auth_ok and cfg["s3_endpoint"] and cfg["bucket"]:
        try:
            store = _make_epoch_store(cfg, dataset_id)
            r2_ok = store.client.check_bucket_access(prefix=cfg["prefix"] or None)
            rec, _ = store.get_owner(dataset_id)
            if rec:
                r2_epoch = rec.get("epoch")
                r2_owner = rec.get("owner")
                if r2_ok and reg_ok and not _preflight_password_ok(cfg, dataset_id, rec):
                    auth_ok = False
        except s3_epoch.S3EpochError as e:
            r2_err = str(e)

    bud = cfg["budget"]
    usage = r2_usage.get_month_usage(
        cfg["registry_dir"],
        dataset=dataset_id,
        warn_threshold=int(bud["class_a_warn"]),
        hard_limit=int(bud["class_a_hard_limit"]),
        per_volume_hard_limit=bud.get("per_volume_class_a_hard_limit"),
    ) if reg_ok else None

    ok = bool(fuse_ok and zerofs_ok and guard_ok and reg_ok and auth_ok and r2_ok)
    payload = {
        "ok": ok,
        "dataset": dataset_id,
        "host_id": cfg["host_id"],
        "fuse_ok": fuse_ok,
        "zerofs_ok": zerofs_ok,
        "guard_mode": guard_mode,
        "guard_ok": guard_ok,
        "sudo_nopass": sudo_ok,
        "registry_dir": cfg["registry_dir"],
        "registry_ok": reg_ok,
        "secrets_ok": auth_ok,
        "r2_ok": r2_ok,
        "r2_epoch": r2_epoch,
        "r2_owner": r2_owner,
        "mem_available_mib": lib.read_mem_available_mib(),
        "r2_usage": usage,
    }
    if r2_err:
        payload["r2_error"] = r2_err
    rc = 0 if ok else (6 if fuse_ok and zerofs_ok and guard_ok and auth_ok and r2_ok else 3)
    if _is_pitr_enabled(ds):
        health = _check_pitr_epochs(cfg, dataset_id)
        payload["pitr_health"] = health
        if health["alert"] and (ok or health["reason"] != "not_initialized"):
            rc = int(health["exit_code"])
            payload.update(reason=health["reason"], message=health["message"])
            if rc == PITR_NOT_INITIALIZED_RC:
                payload["status"] = "not_initialized"
        elif rc:
            payload.update(reason="preflight_failed", message="One or more preflight prerequisites failed")
        payload.update(ok=rc == 0, healthy=rc == 0, alert=rc not in (0, PITR_NOT_INITIALIZED_RC), exit_code=rc)
    _emit(payload, cfg)
    return rc


def _rollback_candidate(st: Optional[Dict[str, Any]]) -> bool:
    """True if a live local server may still carry the epoch bumped before an unreconciled rollback."""
    if not st or st.get("epoch") is None:
        return False
    if not lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
        return False
    if st.get("promoting_pid") and lib.pid_matches(st.get("promoting_pid"), st.get("promoting_starttime")):
        return False
    try:
        local = int(st["epoch"])
        targets = [
            int(st[k]) for k in ("rollback_pending_epoch", "pre_promote_epoch")
            if st.get(k) is not None
        ]
    except (TypeError, ValueError):
        return False
    return any(t != local and t < local for t in targets)


def _restore_own_rollback(spath: str, st: Dict[str, Any], s3_rec: Any, cfg: Dict[str, Any], merge: bool = False) -> bool:
    """Restore local epoch when S3 still names this host at the pre-promote epoch. Caller holds workspace_lock."""
    import copy
    if not _rollback_candidate(st):
        return False
    parsed = lib.parse_valid_owner_record(s3_rec)
    if parsed is None:
        return False
    owner, epoch = parsed
    targets = [
        int(st[k]) for k in ("rollback_pending_epoch", "pre_promote_epoch")
        if st.get(k) is not None
    ]
    if owner != (st.get("host_id") or cfg["host_id"]) or epoch not in targets:
        return False
    before = copy.deepcopy(st) if merge else None
    st["epoch"] = epoch
    if st.get("pre_promote_generation") is not None:
        st["generation"] = st["pre_promote_generation"]
    if st.get("status") == "promoting":
        restored = st.get("pre_promote_status") or "mounted"
        st["status"] = "mounted" if restored == "promoting" else restored
    for k in ("promoting_pid", "promoting_starttime", "rollback_pending_epoch", "rollback_pending_owner"):
        st.pop(k, None)
    if merge:
        merged = lib.merge_state_json(spath, before, st)
        st.clear()
        st.update(merged)
    else:
        lib.write_json_atomic(spath, st)
    return True


def _recover_rollback_before_command(spath: str, dataset_id: str, cfg: Dict[str, Any], st: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Recover an unreconciled rollback before promote/unmount can treat the live server as deposed."""
    if not st or not _rollback_candidate(st):
        return st

    def refuse(detail: str) -> None:
        raise GrailError(
            f"Possible unreconciled epoch rollback for '{dataset_id}' ({detail}); run reconcile first. Live server kept.",
            exit_code=5,
            reason="reconcile_required",
        )

    if st.get("s3_endpoint") and cfg.get("s3_endpoint") and st["s3_endpoint"].rstrip("/") != cfg["s3_endpoint"].rstrip("/"):
        refuse("S3 endpoint differs")
    if st.get("s3_bucket") and cfg.get("bucket") and st["s3_bucket"] != cfg["bucket"]:
        refuse("S3 bucket differs")
    if "s3_prefix" in st and st.get("s3_prefix", "") != cfg.get("prefix", ""):
        refuse("S3 prefix differs")

    if not (cfg.get("s3_endpoint") and cfg.get("bucket") and cfg.get("access_key") and cfg.get("secret_key")):
        refuse("S3 credentials unavailable")
    try:
        rec, _ = _make_epoch_store(cfg, dataset_id).get_owner(dataset_id)
    except s3_epoch.S3EpochError as e:
        refuse(f"cannot read S3 owner: {e}")
    if lib.parse_valid_owner_record(rec) is None:
        refuse("S3 owner record is missing or invalid")
    _restore_own_rollback(spath, st, rec, cfg)
    return st


def _prepare_promote(cfg, dataset_id, guard_mode, owner):
    """Run only independent local preparation while verifying the remote tuple."""
    salt = (owner or {}).get("pw_salt")
    verifier = (owner or {}).get("pw_verifier")
    password = cfg["password"]
    verified = lib.password_session_matches(cfg["runtime_dir"], dataset_id, password, salt, verifier)
    worker = None
    failures = []

    def verify():
        nonlocal verified
        try:
            verified = lib.verify_password_verifier(dataset_id, password, salt, verifier)
        except Exception as exc:
            failures.append(exc)

    if not verified and lib.is_v2_password_verifier(verifier):
        try:
            worker = threading.Thread(target=verify)
            worker.start()
        except RuntimeError:
            # Thread limits must not fail promote; verify synchronously below.
            worker = None
    try:
        _check_admission_and_budget(cfg, dataset_id)
        paths = _mount_paths(cfg, dataset_id, guard_mode)
    finally:
        if worker is not None:
            worker.join()
    if failures:
        raise failures[0]
    if worker is None and not verified and lib.is_v2_password_verifier(verifier):
        verified = lib.verify_password_verifier(dataset_id, password, salt, verifier)
    return verified, paths



_storage_identity = lib.storage_identity
_matches_backend = lib.matches_backend
_safe_dataset_id = lib.safe_dataset_id
_reset_generation = lib.reset_generation
_generation_matches = lib.generation_matches


def _enforce_storage_binding(cfg, dataset_id, *, allow_ring_repair=False):
    return lib.WorkspaceBinding(cfg, dataset_id).check(allow_ring_repair=allow_ring_repair)


def _repair_observation(health):
    return {key: health[key] for key in ("owner", "owner_epoch", "ring_owner_epoch")}


def _record_promotion_transition(spath, state, previous, cfg, target):
    """Publish exactly which CAS may advance this server's owner before attempting it."""
    path = os.path.join(os.path.dirname(spath), "promote_handover.json")
    promote_id = secrets.token_hex(16)
    host = cfg["host_id"]
    transition = {"host_id": host, "promote_id": promote_id, "target_epoch": target,
                  "backend": _storage_identity(cfg), "local_epoch": (state or {}).get("epoch")}
    # A committed return may have no surviving local predecessor. Its proof
    # authorizes recovery only, never permission for an old server to keep writing.
    if previous and _committed_local_promotion(spath, cfg, state or {}, previous):
        transition["committed_id"] = previous["promote_id"]
        transition["committed_epoch"] = previous["epoch"]
    if state and previous and previous.get("owner") == host == state.get("host_id"):
        # A retry can itself be interrupted. Retain proof for the current owner until
        # its replacement CAS commits, without accepting arbitrary same-host bumps.
        retry = lib.promotion_predecessor(spath, state, previous)
        if retry or state.get("epoch") == previous.get("epoch"):
            transition["predecessor"] = lib.server_identity(state)
            if retry:
                transition["previous_id"] = previous["promote_id"]
                transition["previous_epoch"] = previous["epoch"]
    lib.write_json_atomic(path, transition)
    return promote_id


def _committed_local_promotion(spath, cfg, state, owner):
    """Prove the exact CAS independently of permission to keep any old writer."""
    transition = lib.read_json_safe(os.path.join(os.path.dirname(spath), "promote_handover.json"))
    return (isinstance(transition, dict) and owner.get("promote_id")
            and owner["owner"] == transition.get("host_id") == cfg["host_id"]
            and (owner["promote_id"], owner["epoch"]) in (
                (transition.get("promote_id"), transition.get("target_epoch")),
                (transition.get("committed_id"), transition.get("committed_epoch")))
            and state.get("epoch") == transition.get("local_epoch")
            and _matches_backend(transition.get("backend"), cfg))


def _retire_instance(state):
    for key in ("srv_pid", "srv_starttime", "mnt_pid", "mnt_starttime", "watchdog_pid",
                "watchdog_starttime", "mount_id", "sock_9p", "sock_rpc", "target_epoch",
                "pre_promote_epoch", "pre_promote_generation", "pre_promote_status"):
        state.pop(key, None)


def cmd_promote(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    dataset_id = args.dataset
    pitr_enabled_ds = _is_pitr_enabled(ds)
    # Refuse an unrelated destination before any password or compatibility probe.
    _enforce_storage_binding(cfg, dataset_id, allow_ring_repair=pitr_enabled_ds)
    # 1. Pre-validate locally BEFORE touching S3 so a bad host/password NEVER bumps the epoch!
    if not cfg["password"]:
        raise GrailError("Missing ZEROFS_PASSWORD / BOT_WS_PASSWORD", exit_code=3, reason="missing_credentials")
    if len(cfg["password"]) < 8:
        raise GrailError("ZeroFS encryption password must be at least 8 characters", exit_code=3, reason="invalid_password")
    if "$" in cfg["password"]:
        raise GrailError("ZeroFS encryption password must not contain '$'", exit_code=3, reason="invalid_password")
    if not (os.path.exists("/dev/fuse") and shutil.which("fusermount3")):
        raise GrailError("Missing /dev/fuse or fusermount3", exit_code=3, reason="fuse_unavailable")
    if not (os.path.exists(cfg["zerofs_bin"]) and os.access(cfg["zerofs_bin"], os.X_OK)):
        raise GrailError(f"ZeroFS binary missing or not executable: {cfg['zerofs_bin']}", exit_code=3, reason="zerofs_unavailable")

    guard_mode = _resolve_guard_mode(cfg["guard_mode"])
    if guard_mode == "sudo" and not _sudo_nopass_available():
        raise GrailError("guard_mode=sudo requires passwordless sudo", exit_code=3, reason="sudo_unavailable")

    lib.ensure_registry_dir(cfg["registry_dir"])
    spath = _state_path(cfg, dataset_id)

    with lib.workspace_lock(cfg["registry_dir"], dataset_id), r2_usage.batch_ledger(cfg["registry_dir"]):
        repair = _enforce_storage_binding(cfg, dataset_id, allow_ring_repair=pitr_enabled_ds)
        store = _make_epoch_store(cfg, dataset_id, allow_ring_repair=repair is not None)
        if repair is not None:
            health = _check_pitr_epochs(cfg, dataset_id, persist=False)
            if health["reason"] != "ring_epoch_ahead" or _repair_observation(health) != repair:
                raise GrailError("Reset destination changed, repeat pitr-check", reason="storage_reset_unverified")
        # The compatibility probe can itself write to S3. Run it after the
        # locked binding check and before any ownership change.
        if cfg.get("cost_tuning_enabled") and (cfg.get("cost_tuning") or {}).get("skip_compat_check", True):
            _ensure_compat_verified(cfg, store)
        _recover_rollback_before_command(spath, dataset_id, cfg, lib.read_json_safe(spath))

        # 2. Verify before any ownership change. ZeroFS may create a bucket ID on empty storage.
        try:
            prev_rec, prev_etag = store.get_owner(dataset_id)
        except s3_epoch.S3EpochError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason="s3_error") from e

        if cfg.get("ks_backend_guard"):
            _check_ks_backend_record(prev_rec, cfg.get("backend") or "s3_zerofs", dataset_id, "promote")
        cur_owner_ep = int(prev_rec.get("epoch", 0)) if prev_rec else 0
        if args.expect_epoch is not None and cur_owner_ep != args.expect_epoch:
            raise GrailError(
                f"Epoch mismatch for '{dataset_id}': expected {args.expect_epoch}, actual {cur_owner_ep}",
                exit_code=4,
                reason="epoch_promote_failed",
            )

        owner_pw_ok, prepared_paths = _prepare_promote(cfg, dataset_id, guard_mode, prev_rec)
        pw_salt = (prev_rec or {}).get("pw_salt")
        pw_ver = (prev_rec or {}).get("pw_verifier")

        target_s3_url = lib.workspace_s3_url(cfg, dataset_id)
        target_s3_ep = cfg.get("s3_endpoint", "")

        def _verify_pw_ro_fail_closed() -> str:
            try:
                return lib.verify_zerofs_password_ro(
                    binding=lib.WorkspaceBinding(cfg, dataset_id),
                    zerofs_bin=cfg["zerofs_bin"],
                    cfg=cfg,
                    s3_url=target_s3_url,
                    runtime_dir=cfg["runtime_dir"],
                    password=cfg["password"],
                )
            except lib.InvalidPasswordError as e:
                raise GrailError(str(e), exit_code=3, reason="invalid_password") from e
            except lib.ROBucketMissingError as e:
                raise GrailError(str(e), exit_code=5, reason="ro_password_check_failed") from e
            except lib.ROPasswordCheckError as e:
                raise GrailError(str(e), exit_code=5, reason="ro_password_check_failed") from e

        # Carry ring participation across mode changes in the existing owner CAS.
        owner_has_ring = (prev_rec or {}).get("pitr_ring") is True
        coordinate_ring = pitr_enabled_ds or owner_has_ring or _has_pitr_marker(cfg, dataset_id)

        # Optional warm reuse: if --reuse-if-owner and this host already holds a healthy mount at the authoritative S3 epoch
        # for the SAME s3_url/s3_endpoint, verify password and skip epoch bump + cold ZeroFS restart (0 Class A, 1 Class B)!
        if repair is None and getattr(args, "reuse_if_owner", False) and prev_rec is not None:
            prev_st = lib.read_json_safe(spath) or {}
            p_mnt = prev_st.get("mnt", "")
            p_srv_ok = lib.pid_matches(prev_st.get("srv_pid"), prev_st.get("srv_starttime"))
            p_mnt_ok = lib.is_fuse_mounted(p_mnt, expected_mount_id=prev_st.get("mount_id")) if p_mnt else False
            p_fenced = (prev_st.get("status") == "fenced") or lib.check_fenced_in_log(prev_st.get("srv_log", ""))
            p_url_ok = prev_st.get("s3_url") == target_s3_url
            p_ep_ok = (not prev_st.get("s3_endpoint")) or (prev_st.get("s3_endpoint") == target_s3_ep)
            # The first PITR activation must publish its marker with an owner CAS.
            # A prior interrupted fence also requires a fresh promotion.
            ring_ready = not coordinate_ring
            if owner_has_ring and p_srv_ok and p_mnt_ok:
                ring_store = _ring_store(cfg, dataset_id)
                ring, _, warnings = ring_store.read_ring(verify=True)
                if ring is not None:
                    ring_store._assert_ring_intact(ring, warnings, "mount reuse")
                    ring_ready = (not ring.get("handover_pending")
                                  and ring_store._ring_owner_epoch(ring) <= cur_owner_ep)
            if (
                ring_ready
                and prev_rec.get("owner") == cfg["host_id"]
                and prev_st.get("epoch") is not None
                and int(prev_rec.get("epoch", 0)) == int(prev_st["epoch"])
                and p_url_ok
                and p_ep_ok
                and p_srv_ok
                and p_mnt_ok
                and not p_fenced
                and lib.mount_responsive(p_mnt, timeout=2.0)
            ):
                lib.WorkspaceBinding(cfg, dataset_id).check_runtime(
                    prev_st["cfg_path"], sock_9p=prev_st.get("sock_9p"))
                if not owner_pw_ok:
                    _verify_pw_ro_fail_closed()
                    # Password verified by ZeroFS RO -> heal/persist verifier in owner.json & state.json
                    pw_salt, pw_ver = lib.derive_pbkdf2_verifier(dataset_id, cfg["password"])
                    try:
                        store.update_password_verifier(dataset_id, cfg["host_id"], int(prev_rec["epoch"]), pw_salt, pw_ver)
                    except s3_epoch.S3EpochError:
                        pass
                    prev_st["pw_salt"] = pw_salt
                    prev_st["pw_verifier"] = pw_ver
                    lib.write_json_atomic(spath, prev_st)
                active_profile = prev_st.get("sync_profile", "default")
                if active_profile != cfg.get("sync_profile", "default"):
                    raise GrailError(
                        f"Cannot reuse mount of '{dataset_id}': active profile is '{active_profile}', requested '{cfg.get('sync_profile', 'default')}'. Flush and unmount first to change profile.",
                        exit_code=2, reason="profile_mismatch",
                    )
                lib.save_password_session(cfg["runtime_dir"], dataset_id, cfg["password"], pw_salt, pw_ver)
                r2_usage.flush_ledger(cfg["registry_dir"])
                _record_promoted_storage(cfg, dataset_id, pitr_enabled_ds)
                _emit({
                    "ok": True,
                    "dataset": dataset_id,
                    "host_id": cfg["host_id"],
                    "epoch": int(prev_rec["epoch"]),
                    "generation": int(prev_rec.get("generation", prev_st.get("generation", 1))),
                    "mount_path": prev_st.get("public_mnt") or os.path.join(cfg["mount_root"], dataset_id),
                    "actual_mnt": p_mnt,
                    "guard_mode": prev_st.get("guard_mode") or guard_mode,
                    "mount_id": prev_st.get("mount_id"),
                    "pid": prev_st.get("srv_pid"),
                    "sync_profile": active_profile,
                    "ignore_fsync": active_profile == "mirror",
                    "flush_secs": prev_st.get("flush_secs", 10),
                    "reused": True,
                }, cfg)
                return 0

        # Pre-promote password verification:
        # - Fast path: matching pw_verifier in owner.json -> 0 extra S3 ops.
        # - Mismatch / missing verifier / missing owner.json: fall back to fail-closed ZeroFS --read-only check
        #   so a poisoned verifier can never lock out the right password and a wrong password can never poison owner.json!
        used_ro_pw_check = not owner_pw_ok
        if used_ro_pw_check:
            _verify_pw_ro_fail_closed()

        _cur_local_st = lib.read_json_safe(spath)
        _lease_on = float(cfg.get("fencing_poll_secs") or 0.0) > 0.0
        # Fence ring.json at the target epoch before publishing owner.json.
        # Once ring.json's conditional PUT bumps owner_epoch=target_epoch and generation++, no old-epoch
        # snapshot or prune can ever commit regardless of stalls before or during owner.json PUT retries.
        target_epoch = cur_owner_ep + 1
        if repair is not None:
            if lib.parse_valid_owner_record(prev_rec) != (repair["owner"], repair["owner_epoch"]):
                raise GrailError("Owner changed, repeat pitr-check", reason="storage_reset_unverified")
            # Repair only the confirmed epoch. A concurrent higher fence must win.
            target_epoch = repair["ring_owner_epoch"]
        if pitr_enabled_ds:
            # Record the backend before ownership changes, so a crash before local
            # state is written cannot recover onto a different prefix.
            lib.write_json_atomic(os.path.join(os.path.dirname(spath), "pitr-intent.json"), {
                "dataset": dataset_id,
                "s3_endpoint": str(cfg.get("s3_endpoint") or "").rstrip("/"),
                "s3_bucket": cfg.get("bucket"),
                "s3_prefix": str(cfg.get("prefix") or "").strip("/"),
            })
        pitr_ring_fenced = False
        fenced_ring_epoch = target_epoch
        # Legacy owners have no participation bit. Use the fence's own GET
        # as the one-time probe, then cache even a 404 in the owner CAS.
        probe_ring = not coordinate_ring and prev_rec is not None and "pitr_ring" not in prev_rec
        if coordinate_ring or probe_ring:
            from pitr_lib import EpochFencedError

            # The conditional fence freezes the latest committed entries in place.
            # Never replay a saved list. This local deadline is independent of the
            # liveness timeout used to recover a legacy handover_pending flag.
            fence_deadline = time.monotonic() + 30.0
            try:
                ring_store = _ring_store(cfg, dataset_id, allow_ring_repair=repair is not None)
                fres_pre = ring_store.fence_ring_after_handover(
                    owner_epoch=target_epoch,
                    only_if_exists=not pitr_enabled_ds or repair is not None,
                    allow_catchup=repair is None,
                )
                if isinstance(fres_pre, dict) and fres_pre.get("fenced"):
                    coordinate_ring = True
                    pitr_ring_fenced = True
                    fenced_ring_epoch = max(target_epoch, int(fres_pre.get("owner_epoch") or target_epoch))
            except EpochFencedError as exc:
                raise GrailError(
                    f"PITR ring already fenced to a newer epoch for {dataset_id}: {exc}",
                    exit_code=4,
                    reason="epoch_fenced",
                ) from exc
            except Exception as exc:
                raise GrailError(
                    f"PITR ring fence failed before ownership change for {dataset_id}: {exc}; ownership was not changed",
                    exit_code=6,
                    reason="pitr_ring_fence_failed",
                    extra=_transient_extra(exc),
                ) from exc

        if repair is not None and (not pitr_ring_fenced or fenced_ring_epoch != repair["ring_owner_epoch"]):
            raise GrailError("Ring changed, repeat pitr-check", reason="storage_reset_unverified")

        # 3. Atomically advance S3 epoch via CAS (NEVER write unverified pw_verifier before ZeroFS opens the volume!)
        # 4. Persist 'promoting' state BEFORE tearing down old writer.
        # F-04: Wrap BOTH CAS and promoting_state persistence in try/finally so ANY failure after stopping local
        # watchdog respawns it (preserving prior lease_valid_until_bt) or detaches FUSE if respawn fails.

        # Only a fully identified owner can prove a return. Legacy verifier-only
        # records still use their exact ETag, without inventing a predecessor.
        cas_options = {"extra_fields": {"pitr_ring": coordinate_ring}}
        if coordinate_ring or prev_rec is None or prev_rec.get("owner"):
            cas_options["promote_id"] = _record_promotion_transition(
                spath, _cur_local_st, prev_rec, cfg, fenced_ring_epoch)
        if pitr_ring_fenced:
            cas_options["min_new_epoch"] = fenced_ring_epoch
        _handoff_persisted = False
        try:
            try:
                cas_started = time.monotonic()
                if coordinate_ring and cas_started >= fence_deadline:
                    raise GrailError("PITR handover expired before owner CAS, retry promote",
                                     exit_code=5, reason="pitr_handover_expired")
                new_rec, new_etag = store.promote_epoch(
                    dataset_id,
                    cfg["host_id"],
                    expect_epoch=args.expect_epoch,
                    initial_owner=(prev_rec, prev_etag),
                    **cas_options,
                )
            except s3_epoch.S3EpochError as e:
                # Ring stays fenced at target_epoch (never downgraded); retry promote finishes owner.json idempotently.
                raise GrailError(
                    str(e), exit_code=e.exit_code, reason="epoch_promote_failed", extra=_transient_extra(e),
                ) from e

            if pitr_enabled_ds and not _has_pitr_marker(cfg, dataset_id):
                marker_path = os.path.join(os.path.dirname(spath), "pitr-enabled.json")
                lib.write_json_atomic(marker_path, {"dataset": dataset_id})

            promote_id = cas_options.get("promote_id") or new_rec.get("promote_id")
            if repair is not None:
                # Do not activate until the exact owner CAS and repaired ring are
                # visible together and the local barrier has been verified.
                observed = {}
                health = _check_pitr_epochs(cfg, dataset_id, persist=False, owner_observation=observed)
                if (not health["ok"] or observed.get("promote_id") != promote_id
                        or health["owner"] != cfg["host_id"]
                        or health["owner_epoch"] != fenced_ring_epoch
                        or health["ring_owner_epoch"] != fenced_ring_epoch):
                    raise GrailError("Cannot verify repaired ownership, repeat pitr-check",
                                     reason="storage_reset_unverified")
                _persist_pitr_health(cfg, dataset_id, health, confirm_migration=True)
                _enforce_storage_binding(cfg, dataset_id)

            # R4-01: ring.json was already fenced to target_epoch before owner.json advanced;
            # _pre_spawn_fence_ring only re-checks ring.json in the PITR-off 404 case.

            os.makedirs(os.path.dirname(spath), exist_ok=True)
            prev_local = lib.read_json_safe(spath) or {}
            promoting_state = dict(prev_local)
            if (repair is not None or prev_local.get("host_id") != cfg["host_id"]
                    or lib.parse_valid_owner_record(getattr(store, "last_replaced_rec", None))
                    != (cfg["host_id"], prev_local.get("epoch"))
                    or not lib.matches_backend(prev_local, cfg)):
                # Never inherit a cadence delay across takeover or storage change.
                promoting_state.pop("pitr_last_snapshot_ts", None)
                promoting_state.pop("pitr_head_txg", None)
            promoting_state["pre_promote_epoch"] = prev_local.get("epoch")
            promoting_state["pre_promote_generation"] = prev_local.get("generation")
            promoting_state["pre_promote_status"] = prev_local.get("status")
            promoting_state.update({
                "workspace": dataset_id,
                "host_id": cfg["host_id"],
                "epoch": int(new_rec["epoch"]),
                "generation": int(new_rec["generation"]),
                "guard_mode": guard_mode,
                "sync_profile": cfg.get("sync_profile", "default"),
                "ignore_fsync": cfg.get("sync_profile", "default") == "mirror",
                "status": "promoting",
                "desired_mounted": True,
                "promoting_at": lib.now_iso(),
                "promoting_pid": os.getpid(),
                "promoting_starttime": lib.read_proc_starttime(os.getpid()),
            })
            promoting_state["promoting_id"] = promote_id
            try:
                lib.require_retired(prev_local)
            except lib.RetirementUnconfirmed:
                # Keep the old identity and committed target separate in both modes.
                promoting_state["epoch"] = prev_local.get("epoch")
                promoting_state["generation"] = prev_local.get("generation")
                promoting_state["target_epoch"] = new_rec["epoch"]
            else:
                _retire_instance(promoting_state)
            lib.write_json_atomic(spath, promoting_state)
            _handoff_persisted = True
        finally:
            if (
                not _handoff_persisted
                and _cur_local_st
                and lib.pid_matches(_cur_local_st.get("srv_pid"), _cur_local_st.get("srv_starttime"))
                and not lib.pid_matches(_cur_local_st.get("watchdog_pid"), _cur_local_st.get("watchdog_starttime"))
            ):
                try:
                    _wd_log = _cur_local_st.get("wd_log") or os.path.join(os.path.dirname(spath), "watchdog.log")
                    _new_wp, _new_wst = _spawn_watchdog(cfg["bot_ws_bin"], spath, _wd_log)
                    _cur_local_st["watchdog_pid"] = _new_wp
                    _cur_local_st["watchdog_starttime"] = _new_wst
                    lib.write_json_atomic(spath, _cur_local_st)
                except Exception:
                    # Fallback if watchdog respawn fails: detach FUSE so stale reads cannot continue unsupervised.
                    # Only in experimental lease mode; default poll=0 keeps the pre-lease lifecycle.
                    if _lease_on:
                        try:
                            if _cur_local_st.get("mnt"):
                                lib.unmount_fuse(
                                    _cur_local_st["mnt"],
                                    lazy_only=True,
                                    use_sudo=bool(_cur_local_st.get("sudo_mount", False)),
                                    expected_mount_id=_cur_local_st.get("mount_id"),
                                )
                            lib.terminate_pid(
                                _cur_local_st.get("mnt_pid"),
                                timeout=2.0,
                                expected_starttime=_cur_local_st.get("mnt_starttime"),
                                use_sudo=bool(_cur_local_st.get("sudo_mount", False)),
                            )
                        except Exception:
                            pass

        # Only the already verified remote tuple can be cached during startup.
        # After an RO check, derive locally but publish only after the owner recheck.
        password_error = None

        def prepare_password():
            nonlocal pw_salt, pw_ver, password_error
            try:
                if owner_pw_ok:
                    lib.save_password_session(cfg["runtime_dir"], dataset_id, cfg["password"], pw_salt, pw_ver)
                else:
                    pw_salt, pw_ver = lib.derive_pbkdf2_verifier(dataset_id, cfg["password"])
            except Exception as exc:
                password_error = exc

        spawn_tracker = {
            "srv_started": False,
            "ring_fenced": pitr_ring_fenced,
            "ring_fence_attempted": pitr_ring_fenced,
        }

        def _pre_spawn_fence_ring() -> None:
            if pitr_ring_fenced:
                return
            # PITR-off 404 case: re-check ring.json once right before spawn (closes P1-1 TOCTOU).
            # N-03: mark fence attempted BEFORE the network call so an ambiguous/lost response
            # after R2 committed the fence NEVER rolls owner.json back behind ring.json.
            spawn_tracker["ring_fence_attempted"] = True
            try:
                fres = ring_store.fence_ring_after_handover(
                    owner_epoch=int(new_rec["epoch"]), only_if_exists=True)
                if isinstance(fres, dict) and fres.get("fenced"):
                    spawn_tracker["ring_fenced"] = True
                elif isinstance(fres, dict) and not fres.get("fenced") and not fres.get("created"):
                    # Clean PITR-off 404 (no ring.json existed and no PUT was sent): rollback remains safe.
                    spawn_tracker["ring_fence_attempted"] = False
            except EpochFencedError as exc:
                raise GrailError(
                    f"PITR ring fence detected newer owner epoch for {dataset_id}: {exc}",
                    exit_code=4,
                    reason="epoch_fenced",
                ) from exc
            except Exception as exc:
                raise GrailError(
                    f"PITR ring fence failed before ZeroFS spawn for {dataset_id}: {exc}; not mounting, retry promote or fence before use",
                    exit_code=6,
                    reason="pitr_ring_fence_failed",
                    extra=_transient_extra(exc),
                ) from exc

        try:
            try:
                worker = threading.Thread(target=prepare_password)
                worker.start()
            except RuntimeError:
                worker = None
                prepare_password()
            try:
                res = _mount_internal(
                    cfg,
                    dataset_id,
                    guard_mode=guard_mode,
                    epoch=int(new_rec["epoch"]),
                    generation=int(new_rec["generation"]),
                    store=store,
                    handover=True,
                    spawn_tracker=spawn_tracker,
                    used_ro_pw_check=used_ro_pw_check,
                    pre_spawn_hook=_pre_spawn_fence_ring if coordinate_ring else None,
                    prepared_paths=prepared_paths,
                    cas_started=cas_started,
                    had_local_predecessor=any(
                        lib.pid_matches(prev_local.get(k + "_pid"), prev_local.get(k + "_starttime"))
                        for k in ("srv", "mnt", "watchdog")
                    ),
                )
            finally:
                if worker is not None:
                    worker.join()
        except Exception as mount_error:
            # If ZeroFS RW never spawned AND ring.json was not yet fenced to the new epoch,
            # safely rollback owner.json via If-Match ONLY to the exact record replaced by our CAS
            # (prevents ABA rewind, stale generation/flushed_at, and ring.owner_epoch > owner.epoch).
            exact_prev = getattr(store, "last_replaced_rec", None)
            _rolled_back = False
            if (
                not isinstance(mount_error, (lib.RetirementUnconfirmed, lib.StorageBindingError))
                and not spawn_tracker["srv_started"]
                and not spawn_tracker.get("ring_fenced")
                and not spawn_tracker.get("ring_fence_attempted")
                and exact_prev is not None
                and new_etag
                and int(new_rec.get("epoch", 0)) == int(exact_prev.get("epoch", 0)) + 1
                and new_rec.get("prev_owner") == exact_prev.get("owner")
            ):
                # Journal both sides before the rollback CAS. Only a failed flush of
                # our own predecessor can leave the live server on the rollback path.
                # Recovery compares the bumped owner epoch with pre_promote_epoch.
                intent = lib.read_state_strict(spath)
                if (getattr(mount_error, "reason", None) == "handover_flush_failed"
                        and exact_prev.get("owner") == cfg["host_id"]
                        and exact_prev.get("epoch") == intent.get("pre_promote_epoch")):
                    intent["epoch"] = new_rec["epoch"]
                    intent["generation"] = new_rec["generation"]
                    intent.pop("target_epoch", None)
                intent["rollback_pending_epoch"] = exact_prev["epoch"]
                intent["rollback_pending_owner"] = exact_prev["owner"]
                lib.write_json_atomic(spath, intent)
                _rolled_back = bool(store.rollback_epoch(dataset_id, new_etag, exact_prev))
            st_fail = lib.read_json_safe(spath) or promoting_state
            _handover_kept = (
                isinstance(st_fail, dict)
                and getattr(sys.exc_info()[1], "reason", None) == "handover_flush_failed"
                and lib.pid_matches(st_fail.get("srv_pid"), st_fail.get("srv_starttime"))
            )
            if _handover_kept:
                # Predecessor is still alive with dirty data. Restore its pre-promote epoch/status
                # so its watchdog and reconcile do not treat the rolled-back S3 epoch as a takeover.
                _s3_epoch_now = None
                try:
                    _rb_rec, _ = store.get_owner(dataset_id)
                    _parsed_rb = lib.parse_valid_owner_record(_rb_rec)
                    if _parsed_rb is not None:
                        _s3_epoch_now = _parsed_rb[1]
                except Exception:
                    _s3_epoch_now = None
                # Restore the predecessor epoch only if S3 was rolled back to it.
                # If rollback did not happen, S3 still holds the bumped epoch owned by us.
                if _rolled_back and exact_prev is not None and exact_prev.get("epoch") is not None:
                    # Trust the rollback result itself. A later owner read can fail even though
                    # S3 was already restored to the predecessor epoch.
                    st_fail["epoch"] = int(exact_prev["epoch"])
                    if exact_prev.get("generation") is not None:
                        st_fail["generation"] = exact_prev["generation"]
                    elif st_fail.get("pre_promote_generation") is not None:
                        st_fail["generation"] = st_fail["pre_promote_generation"]
                elif (
                    st_fail.get("pre_promote_epoch") is not None
                    and _s3_epoch_now is not None
                    and int(st_fail["pre_promote_epoch"]) == int(_s3_epoch_now)
                ):
                    st_fail["epoch"] = st_fail["pre_promote_epoch"]
                    if st_fail.get("pre_promote_generation") is not None:
                        st_fail["generation"] = st_fail["pre_promote_generation"]
                _rollback_known = _rolled_back or _s3_epoch_now is not None
                if _rollback_known:
                    st_fail.pop("rollback_pending_epoch", None)
                    st_fail.pop("rollback_pending_owner", None)
                _restored_status = st_fail.get("pre_promote_status") or "mounted"
                if _restored_status == "promoting":
                    _restored_status = "mounted"
                st_fail["status"] = _restored_status
                st_fail.pop("promoting_pid", None)
                st_fail.pop("promoting_starttime", None)
                _epoch_kept_bumped = (
                    not _rolled_back
                    and _s3_epoch_now is not None
                    and st_fail.get("pre_promote_epoch") is not None
                    and int(_s3_epoch_now) == int(st_fail.get("epoch") or 0)
                    and int(st_fail.get("epoch") or 0) > int(st_fail["pre_promote_epoch"])
                )
                if _epoch_kept_bumped:
                    # P0-2: owner.json retained the bumped epoch (e.g. ring already fenced); clear stale
                    # pre_promote_* markers and restart watchdog so it caches the new local_epoch.
                    st_fail.pop("pre_promote_epoch", None)
                    st_fail.pop("pre_promote_generation", None)
                    st_fail.pop("pre_promote_status", None)
                    if lib.pid_matches(st_fail.get("watchdog_pid"), st_fail.get("watchdog_starttime")):
                        try:
                            lib.terminate_pid(
                                st_fail.get("watchdog_pid"),
                                timeout=2.0,
                                expected_starttime=st_fail.get("watchdog_starttime"),
                            )
                        except (OSError, subprocess.SubprocessError) as exc:
                            raise lib.RetirementUnconfirmed("Watchdog stop failed") from exc
                        lib.require_retired(dict(st_fail, mnt=None), roles=("watchdog",), timeout=0.75)
                        st_fail["watchdog_pid"] = None
                        st_fail["watchdog_starttime"] = None
                # Persist the restored epoch/status BEFORE respawning the watchdog.
                # The watchdog caches local_epoch from state.json at startup; spawning first
                # can cache the bumped promoting epoch and later skip log-based fencing.
                lib.write_json_atomic(spath, st_fail)
                if not lib.pid_matches(st_fail.get("watchdog_pid"), st_fail.get("watchdog_starttime")):
                    try:
                        _wd_log = st_fail.get("wd_log") or os.path.join(os.path.dirname(spath), "watchdog.log")
                        _wp, _wst = _spawn_watchdog(cfg["bot_ws_bin"], spath, _wd_log)
                        st_fail["watchdog_pid"] = _wp
                        st_fail["watchdog_starttime"] = _wst
                    except Exception:
                        pass
            else:
                st_fail["status"] = "promote_failed"
            lib.write_json_atomic(spath, st_fail)
            raise

        if password_error is not None:
            raise password_error
        if used_ro_pw_check:
            try:
                store.update_password_verifier(dataset_id, cfg["host_id"], int(new_rec["epoch"]), pw_salt, pw_ver)
            except s3_epoch.S3EpochError:
                pass
            st_ok = lib.read_json_safe(spath)
            if st_ok:
                st_ok["pw_salt"] = pw_salt
                st_ok["pw_verifier"] = pw_ver
                lib.write_json_atomic(spath, st_ok)
            lib.save_password_session(cfg["runtime_dir"], dataset_id, cfg["password"], pw_salt, pw_ver)

        _record_promoted_storage(cfg, dataset_id, pitr_enabled_ds)

    _emit(res, cfg)
    return 0


def cmd_status(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    dataset_id = args.dataset
    spath = _state_path(cfg, dataset_id)
    st = lib.read_json_safe(spath) or {}

    r2_epoch = None
    r2_owner = None
    r2_generation = None
    r2_promote_id = None
    r2_ok = False
    r2_err = None
    r2_exit_code = 3
    if cfg["s3_endpoint"] and cfg["bucket"] and cfg["access_key"] and cfg["secret_key"]:
        try:
            with r2_usage.batch_ledger(cfg["registry_dir"]):
                store = _make_epoch_store(cfg, dataset_id)
                rec, _ = store.get_owner(dataset_id)
            r2_ok = True
            if rec:
                r2_epoch = rec.get("epoch")
                r2_owner = rec.get("owner")
                r2_generation = rec.get("generation")
                r2_promote_id = rec.get("promote_id")
        except s3_epoch.S3EpochError as e:
            r2_err = str(e)
            r2_exit_code = e.exit_code

    actual_mnt = st.get("mnt", "")
    srv_alive = lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
    mnt_alive = lib.pid_matches(st.get("mnt_pid"), st.get("mnt_starttime"))
    wd_alive = lib.pid_matches(st.get("watchdog_pid"), st.get("watchdog_starttime"))
    mounted = lib.is_fuse_mounted(actual_mnt, expected_mount_id=st.get("mount_id")) if actual_mnt else False
    fenced_recorded = (st.get("status") == "fenced") or lib.check_fenced_in_log(st.get("srv_log", ""))
    fenced = fenced_recorded
    epoch_lag = False
    if r2_ok and r2_epoch is not None and st.get("epoch") is not None:
        if int(r2_epoch) > int(st["epoch"]) or (r2_owner and r2_owner != cfg["host_id"]):
            fenced = True
        epoch_lag = int(r2_epoch) > int(st["epoch"])
    # True only when fenced is explained solely by the local registry epoch lagging
    # behind an owner record still owned by this host.
    fenced_epoch_lag_only = bool(fenced and epoch_lag and not fenced_recorded
                                and not (r2_owner and r2_owner != cfg["host_id"]))

    mount_state = st.get("status", "unmounted")
    if mounted and srv_alive and not fenced:
        mount_state = "mounted"
    elif fenced and mount_state in ("mounted", "fenced", "lease_expired", "remount_required"):
        mount_state = "fenced"
    elif mount_state in ("lease_expired", "remount_required") and srv_alive:
        pass
    elif not mounted and mount_state == "mounted":
        mount_state = "crashed"

    degraded = bool(mounted and srv_alive and not wd_alive)

    bud = cfg["budget"]
    usage = r2_usage.get_month_usage(
        cfg["registry_dir"],
        dataset=dataset_id,
        warn_threshold=int(bud["class_a_warn"]),
        hard_limit=int(bud["class_a_hard_limit"]),
        per_volume_hard_limit=bud.get("per_volume_class_a_hard_limit"),
    )

    payload: Dict[str, Any] = {
        "ok": True,
        "dataset": dataset_id,
        "host_id": cfg["host_id"],
        "r2_ok": r2_ok,
        "r2_epoch": r2_epoch,
        "r2_owner": r2_owner,
        "r2_generation": r2_generation,
        "r2_promote_id": r2_promote_id,
        "fenced_epoch_lag_only": fenced_epoch_lag_only,
        "local_epoch": st.get("epoch"),
        "local_generation": st.get("generation"),
        "mount_state": mount_state,
        "degraded": degraded,
        "fenced_reason": st.get("fenced_reason"),
        "remount_required": bool(st.get("remount_required", False)),
        "takeover_hook_result": st.get("takeover_hook_result"),
        "mount_path": st.get("public_mnt") or os.path.join(cfg["mount_root"], dataset_id),
        "actual_mnt": actual_mnt or None,
        "guard_mode": st.get("guard_mode"),
        "mounted": mounted,
        # Report the profile of the actual mount, not just the current config.
        "sync_profile": (st.get("sync_profile", "default") if (mounted or srv_alive) else cfg.get("sync_profile", "default")),
        "configured_sync_profile": cfg.get("sync_profile", "default"),
        "ignore_fsync": ((st.get("sync_profile", "default") if (mounted or srv_alive) else cfg.get("sync_profile", "default")) == "mirror"),
        "flush_secs": (st.get("flush_secs", 10) if (mounted or srv_alive) else cfg.get("flush_secs", 10)),
        "mount_id": st.get("mount_id") if mounted else None,
        "pid": st.get("srv_pid") if srv_alive else None,
        "srv_alive": srv_alive,
        "mnt_alive": mnt_alive,
        "watchdog_alive": wd_alive,
        "fenced": fenced,
        "rss_mib": round(
            lib.read_proc_rss_mib(st.get("srv_pid"), st.get("srv_starttime"))
            + lib.read_proc_rss_mib(st.get("mnt_pid"), st.get("mnt_starttime")),
            2,
        ),
        "r2_usage": usage,
    }
    if r2_err:
        payload["r2_error"] = r2_err
    rc = 0
    if _is_pitr_enabled(ds):
        health = _check_pitr_epochs(cfg, dataset_id)
        payload["pitr_health"] = health
        payload["healthy"] = not health["alert"]
        payload["alert"] = health["alert"]
        if health["alert"]:
            payload["ok"] = False
            payload["degraded"] = health["reason"] != "not_initialized"
            if health["reason"] == "not_initialized":
                payload["status"] = "not_initialized"
                payload["alert"] = False
            payload["reason"] = health["reason"]
            payload["message"] = health["message"]
            payload["exit_code"] = health["exit_code"]
            rc = int(health["exit_code"])
    if not r2_ok:
        if r2_err:
            detail = "S3/R2 state is unavailable; see r2_error in the JSON output and check endpoint, bucket, and credentials"
        else:
            detail = "S3/R2 state is unavailable because the endpoint, bucket, or credentials are not configured"
        print(f"[grailctl] WARN status dataset={dataset_id}: {detail}; local status is still reported", file=sys.stderr)
        if getattr(args, "fail_on_remote_error", False):
            # Keep an existing PITR failure code consistent with its reported reason.
            if rc == 0:
                rc = r2_exit_code
            payload["ok"] = False
            payload["exit_code"] = rc
    _emit(payload, cfg)
    return rc


def _same_flush_instance(spath, original, generation, cfg):
    current = lib.read_json_safe(spath)
    return (current and _generation_matches(os.path.dirname(spath), generation, cfg)
            and current.get("status") != "fenced" and lib.same_server_instance(original, current))


def _merge_flush_state(spath, base, updated):
    """Merge flush fields into the current state. Do not recreate a state removed by reset."""
    if not os.path.exists(spath):
        return
    try:
        lib.merge_state_json(spath, base if isinstance(base, dict) else {}, updated)
    except (OSError, ValueError) as exc:
        print(f"[grailctl] WARN flush_state_merge_failed: {exc}", file=sys.stderr)


def _pitr_hook_source_skip_reason(spath: str, source: str) -> Optional[str]:
    """Return a reason to skip the automatic PITR snapshot, or None if the source is safe."""
    import stat as _stat
    cur = lib.read_json_safe(spath) or {}
    mnt = cur.get("mnt")
    if (
        not mnt
        or not lib.pid_matches(cur.get("srv_pid"), cur.get("srv_starttime"))
        or not lib.is_fuse_mounted(mnt, expected_mount_id=cur.get("mount_id"))
    ):
        return "volume_not_mounted"
    if not os.path.isdir(source):
        return "source_missing"
    # Data is <mount>/data, or a rootless public symlink to it; it need not itself be a mountpoint.
    real_mnt = os.path.realpath(mnt)
    real_src = os.path.realpath(source)
    if os.path.commonpath([real_mnt, real_src]) != real_mnt:
        return "source_not_on_mounted_volume"
    if os.stat(real_src).st_dev != os.stat(real_mnt).st_dev:
        return "source_not_on_mounted_volume"

    ex_dirs = pitr_lib.DEFAULT_EXCLUDE_DIRS if pitr_lib is not None else {"__pycache__", ".venv", "node_modules", ".grail-rollback"}
    ex_exts = pitr_lib.DEFAULT_EXCLUDE_EXTS if pitr_lib is not None else {".tmp", ".pyc"}
    ex_names = pitr_lib.DEFAULT_EXCLUDE_NAMES if pitr_lib is not None else {".DS_Store"}
    metadata = {".grail-current.json", ".grail-receipt.json", ".grail-excluded-paths.json"}

    def _raise(err):
        raise err

    for dirpath, dirnames, filenames in os.walk(real_src, onerror=_raise, followlinks=False):
        dirnames[:] = [d for d in dirnames if d not in ex_dirs]
        for fn in filenames:
            if fn in ex_names or os.path.splitext(fn)[1] in ex_exts:
                continue
            if dirpath == real_src and fn in metadata:
                continue
            if _stat.S_ISREG(os.lstat(os.path.join(dirpath, fn)).st_mode):
                return None
    return "source_empty"


def cmd_flush(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    import copy
    dataset_id = args.dataset
    pitr_enabled = bool(getattr(args, "pitr_source", None)) or _is_pitr_enabled(ds)
    _enforce_storage_binding(cfg, dataset_id)
    store = _make_epoch_store(cfg, dataset_id)
    spath = _state_path(cfg, dataset_id)

    with lib.workspace_lock(cfg["registry_dir"], dataset_id), r2_usage.batch_ledger(cfg["registry_dir"]):
        _enforce_storage_binding(cfg, dataset_id)
        if pitr_enabled:
            reset_generation = _reset_generation(os.path.dirname(spath))
        st = lib.read_json_safe(spath)
        _flush_base = copy.deepcopy(st) if isinstance(st, dict) else {}
        if not st or st.get("status") in ("unmounted", "idle_unmounted", "budget_stopped"):
            raise GrailError(f"Dataset '{dataset_id}' is not mounted locally", exit_code=6, reason="not_mounted")
        srv_alive = lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
        if st.get("status") == "fenced" or lib.check_fenced_in_log(st.get("srv_log", "")):
            raise GrailError(
                f"Dataset '{dataset_id}' local writer is fenced ({st.get('fenced_reason') or 'fenced'})",
                exit_code=4,
                reason="fenced",
            )
        if not srv_alive:
            if st.get("status") in ("mounted", "crashed") and st.get("epoch") is not None:
                try:
                    cur_dead, _ = store.get_owner(dataset_id)
                except s3_epoch.S3EpochError as e:
                    raise GrailError(f"Dataset '{dataset_id}' local server stopped and S3 unreachable: {e}", exit_code=e.exit_code, reason="s3_error") from e
                if (not cur_dead) or int(cur_dead.get("epoch", 0)) != int(st["epoch"]) or cur_dead.get("owner") != cfg["host_id"]:
                    raise GrailError(
                        f"Stale writer (already stopped): S3 owner={cur_dead.get('owner') if cur_dead else None} "
                        f"epoch={cur_dead.get('epoch') if cur_dead else None}, local host={cfg['host_id']} epoch={st['epoch']}",
                        exit_code=4,
                        reason="fenced",
                    )
            raise GrailError(f"Dataset '{dataset_id}' is not mounted locally", exit_code=6, reason="not_mounted")

        local_epoch = int(st.get("epoch") or 0)
        target_epoch = args.epoch if args.epoch is not None else local_epoch
        if args.epoch is not None and local_epoch != args.epoch:
            raise GrailError(
                f"Local epoch mismatch for '{dataset_id}': expected {args.epoch}, local {local_epoch}",
                exit_code=4,
                reason="epoch_mismatch",
            )

        # Verify authoritative S3 ownership BEFORE flushing
        try:
            cur, cur_etag = store.get_owner(dataset_id)
        except s3_epoch.S3EpochError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason="s3_error") from e
        if not cur or int(cur.get("epoch", 0)) != target_epoch or cur.get("owner") != cfg["host_id"]:
            raise GrailError(
                f"Stale writer: S3 owner={cur.get('owner') if cur else None} epoch={cur.get('epoch') if cur else None}, "
                f"local host={cfg['host_id']} epoch={target_epoch}",
                exit_code=4,
                reason="fenced",
            )

        cpath = st.get("cfg_path", "")
        if not cpath or not os.path.exists(cpath):
            raise GrailError(f"Missing runtime zerofs.toml for '{dataset_id}'", exit_code=6, reason="missing_runtime_cfg")

        binding = lib.WorkspaceBinding(cfg, dataset_id)
        binding.check_runtime(cpath, sock_9p=st.get("sock_9p"))
        # Real S3 durability barrier via zerofs flush
        try:
            lib.zerofs_flush(cfg["zerofs_bin"], cpath, binding=binding, timeout=30.0)
        except subprocess.TimeoutExpired as e:
            raise GrailError(f"zerofs flush timed out for '{dataset_id}'", exit_code=5, reason="flush_timeout") from e
        except Exception as e:
            if lib.check_fenced_in_log(st.get("srv_log", "")):
                raise GrailError(f"Writer fenced during flush: {e}", exit_code=4, reason="fenced") from e
            # Watchdog may have SIGKILLed srv_pid on epoch takeover before writing state.json (holding lock)
            try:
                cur_err, _ = store.get_owner(dataset_id)
            except s3_epoch.S3EpochError:
                cur_err = None
            if cur_err and (int(cur_err.get("epoch", 0)) != target_epoch or cur_err.get("owner") != cfg["host_id"]):
                raise GrailError(
                    f"Writer fenced during flush (S3 owner={cur_err.get('owner')} epoch={cur_err.get('epoch')}): {e}",
                    exit_code=4,
                    reason="fenced",
                ) from e
            raise GrailError(f"zerofs flush failed: {e}", exit_code=5, reason="flush_failed") from e

        # Confirm generation in S3 owner record via If-Match (unless --skip-owner-update is passed)
        if getattr(args, "skip_owner_update", False):
            # Re-verify S3 ownership after flush (0 Class A, 1 Class B) so concurrent takeover is never missed!
            try:
                cur_after, _ = store.get_owner(dataset_id)
            except s3_epoch.S3EpochError as e:
                raise GrailError(str(e), exit_code=e.exit_code, reason="s3_error") from e
            if (
                lib.check_fenced_in_log(st.get("srv_log", ""))
                or not cur_after
                or int(cur_after.get("epoch", 0)) != target_epoch
                or cur_after.get("owner") != cfg["host_id"]
            ):
                raise GrailError(
                    f"Writer fenced during flush: S3 owner={cur_after.get('owner') if cur_after else None} "
                    f"epoch={cur_after.get('epoch') if cur_after else None}, local host={cfg['host_id']} epoch={target_epoch}",
                    exit_code=4,
                    reason="fenced_after_flush",
                )
            conf_epoch = target_epoch
            conf_gen = int(cur_after.get("generation", st.get("generation", 1)))
            flushed_at = lib.now_iso()
            st["flushed_at"] = flushed_at
            _merge_flush_state(spath, _flush_base, st)
            owner_updated = False
        else:
            try:
                # Reuse the pre-flush owner read: If-Match on its ETag proves the owner did not
                # change during the flush, and saves one owner.json GET per flush.
                updated = store.record_flush(dataset_id, cfg["host_id"], target_epoch,
                                             initial_owner=(cur, cur_etag))
            except s3_epoch.S3EpochError as e:
                raise GrailError(str(e), exit_code=e.exit_code, reason="fenced_after_flush") from e
            conf_epoch = int(updated["epoch"])
            conf_gen = int(updated["generation"])
            flushed_at = updated["flushed_at"]
            st["generation"] = conf_gen
            st["flushed_at"] = flushed_at
            _merge_flush_state(spath, _flush_base, st)
            owner_updated = True

    pitr_result = None
    pitr_source = getattr(args, "pitr_source", None) or ds.get("pitr_source_dir")
    if pitr_enabled and pitr_source:
        pitr_interval = getattr(args, "pitr_interval_secs", None)
        if pitr_interval is None:
            pitr_interval = int(ds.get("pitr_interval_secs", 0) or 0)
        pitr_full = bool(getattr(args, "pitr_full", False))
        pitr_force = bool(getattr(args, "pitr_force", False))
        pitr_tier = getattr(args, "pitr_tier", None) or ds.get("pitr_tier") or "hot"
        now_ts = time.time()
        last_pitr_ts = float(st.get("pitr_last_snapshot_ts") or 0.0)
        try:
            # Configured hooks must read this mounted volume. Explicit local
            # --pitr-source exports also support independent source trees.
            pitr_skip = None if getattr(args, "pitr_source", None) else _pitr_hook_source_skip_reason(spath, pitr_source)
        except Exception as exc:
            pitr_skip = "source_check_failed"
            print(f"[grailctl] WARN pitr_source_check_failed dataset={dataset_id}: {lib.redact_secrets(str(exc), cfg)}", file=sys.stderr)
        if pitr_skip:
            print(f"[grailctl] WARN pitr_post_sync_skipped dataset={dataset_id} reason={pitr_skip} source={pitr_source}", file=sys.stderr)
            pitr_result = {"ok": True, "skipped": True, "reason": pitr_skip}
        elif pitr_interval > 0 and not pitr_full and not pitr_force and (now_ts - last_pitr_ts) < pitr_interval:
            pitr_result = {"ok": True, "skipped": True, "reason": "cadence", "next_due_in_secs": round(pitr_interval - (now_ts - last_pitr_ts), 1)}
        else:
            try:
                with lib.history_lock(cfg["registry_dir"], dataset_id):
                    _enforce_storage_binding(cfg, dataset_id)
                    if not _same_flush_instance(spath, _flush_base, reset_generation, cfg):
                        raise GrailError("Server replaced since flush", reason="instance_changed")
                    _refuse_unmounted_snapshot_source(cfg, dataset_id, pitr_source)
                    pstore = _make_pitr_store(cfg, dataset_id, check_epoch=True)
                    snap_res = pstore.snapshot(
                        pitr_source,
                        tier=pitr_tier,
                        full=pitr_full,
                        force=pitr_force,
                        expected_epoch=conf_epoch,
                    )
                    with lib.state_write_lock(spath):
                        if _same_flush_instance(spath, _flush_base, reset_generation, cfg):
                            updated = dict(_flush_base, pitr_last_snapshot_ts=now_ts)
                            if not snap_res.get("skipped") and snap_res.get("uberblock"):
                                updated["pitr_head_txg"] = snap_res["uberblock"].get("txg")
                            _merge_flush_state(spath, _flush_base, updated)
                pitr_result = {"ok": True, **snap_res}
            except Exception as exc:
                unavailable = (
                    (pitr_lib is not None and isinstance(exc, pitr_lib.PitrUnavailableError))
                    or (isinstance(exc, GrailError) and exc.reason == "pitr_unavailable")
                )
                if unavailable:
                    message = (
                        "PITR snapshot was not created because the Python cryptography package is unavailable "
                        "(install cryptography>=51.0.1). The data flush succeeded. "
                        "Install or repair cryptography in the Python environment used by Keelstate, "
                        "then run history snapshot"
                    )
                    print(f"[grailctl] WARN pitr_post_sync_failed dataset={dataset_id} reason=pitr_unavailable: {message}",
                          file=sys.stderr)
                    pitr_result = {"ok": False, "reason": "pitr_unavailable", "exit_code": 3, "error": message}
                else:
                    print(f"[grailctl] WARN pitr_post_sync_failed dataset={dataset_id}: {lib.redact_secrets(str(exc), cfg)}", file=sys.stderr)
                    pitr_result = {"ok": False, "error": str(exc)}

    out_payload: Dict[str, Any] = {
        "ok": True,
        "dataset": dataset_id,
        "confirmed_epoch": conf_epoch,
        "confirmed_generation": conf_gen,
        "flushed_at": flushed_at,
        "owner_updated": owner_updated,
    }
    if pitr_result is not None:
        out_payload["pitr"] = pitr_result
    _emit(out_payload, cfg)
    return 0


def cmd_unmount(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    dataset_id = args.dataset
    spath = _state_path(cfg, dataset_id)
    lib.ensure_registry_dir(cfg["registry_dir"])

    with lib.workspace_lock(cfg["registry_dir"], dataset_id):
        st = lib.read_json_safe(spath)
        if not st:
            transition_path = os.path.join(os.path.dirname(spath), "promote_handover.json")
            pending = lib.read_json_safe(transition_path)
            if pending and pending.get("promote_id"):
                target = pending["target_epoch"]
                if args.epoch is not None and int(args.epoch) < target:
                    _emit({"ok": True, "dataset": dataset_id, "unmounted": False,
                           "reason": "newer_epoch_active", "epoch": target}, cfg)
                    return 0
                # Write intent before retiring the transition. No epoch or live
                # instance is inferred from an attempted (possibly failed) CAS.
                lib.write_json_atomic(spath, {
                    **pending["backend"], "workspace": dataset_id, "host_id": pending["host_id"],
                    "desired_mounted": False, "status": "unmounted", "unmounted_at": lib.now_iso(),
                })
                os.unlink(transition_path)
            _emit({"ok": True, "dataset": dataset_id, "unmounted": True, "already_unmounted": True, "epoch": args.epoch}, cfg)
            return 0

        st = _recover_rollback_before_command(spath, dataset_id, cfg, st)
        local_epoch = st.get("epoch")
        if args.epoch is not None and local_epoch is not None and int(local_epoch) > int(args.epoch):
            _emit({
                "ok": True,
                "dataset": dataset_id,
                "unmounted": False,
                "reason": "newer_epoch_active",
                "epoch": int(local_epoch),
            }, cfg)
            return 0

        binding = lib.WorkspaceBinding(cfg, dataset_id)
        if lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")) and st.get("cfg_path"):
            binding.check_runtime(st["cfg_path"], sock_9p=st.get("sock_9p"))
        prev_status = st.get("status")
        st["status"] = "unmounting"
        st["desired_mounted"] = False
        lib.write_json_atomic(spath, st)

        # Keep watchdog (zerofs otrace) alive through unmount flushes and server shutdown so
        # shutdown/flush/orphan-sweep S3 ops are counted accurately in r2_usage.json!
        force_unmount = bool(getattr(args, "force", False))
        flushed = False
        srv_alive = lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
        fenced = (prev_status == "fenced") or lib.check_fenced_in_log(st.get("srv_log", ""))
        cpath = st.get("cfg_path", "")
        def _confirm_s3_fenced() -> bool:
            if not (cfg.get("access_key") and cfg.get("secret_key")):
                return False
            st_epoch = st.get("epoch")
            st_host = st.get("host_id")
            if st_epoch is None or not st_host:
                return False
            # Bind ownership check strictly to the mounted instance's recorded backend identity.
            # Legacy mounts without s3_endpoint/s3_bucket return False rather than guessing from current CLI cfg.
            st_ep = st.get("s3_endpoint")
            st_bucket = st.get("s3_bucket")
            st_prefix = st.get("s3_prefix", "")
            if not (st_ep and st_bucket and "s3_prefix" in st):
                return False
            if cfg.get("s3_endpoint") and st_ep.rstrip("/") != cfg["s3_endpoint"].rstrip("/"):
                return False
            if cfg.get("bucket") and st_bucket != cfg["bucket"]:
                return False
            if st_prefix != cfg.get("prefix", ""):
                return False
            try:
                _st_cfg = dict(cfg)
                _st_cfg["s3_endpoint"] = st_ep
                _st_cfg["bucket"] = st_bucket
                _st_cfg["prefix"] = st_prefix
                _st_check = _make_epoch_store(_st_cfg, dataset_id)
                _rec, _ = _st_check.get_owner(dataset_id, timeout_override=5.0, max_attempts_override=1)
                _parsed = lib.parse_valid_owner_record(_rec)
                if _parsed is None:
                    return False
                _rec_owner, _rec_epoch = _parsed
                return bool((_rec_epoch != int(st_epoch) or _rec_owner != st_host)
                            and not lib.promotion_predecessor(spath, st, _rec))
            except Exception:
                return False

        unmount_flush_err: Optional[Exception] = None

        # Default (and legacy) profile: flush while the volume is still mounted.
        if st.get("sync_profile", "default") != "mirror" and srv_alive and not fenced and cpath and os.path.exists(cpath):
            try:
                lib.zerofs_flush(cfg["zerofs_bin"], cpath, binding=binding, timeout=20.0)
                flushed = True
            except Exception as e:
                fenced = fenced or lib.check_fenced_in_log(st.get("srv_log", "")) or _confirm_s3_fenced()
                if not force_unmount and not fenced:
                    if lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
                        # Keep live server, mount and watchdog alive so unflushed data is NOT discarded!
                        st["status"] = "mounted"
                        st["desired_mounted"] = True
                        lib.write_json_atomic(spath, st)
                        raise GrailError(
                            f"Unmount aborted: zerofs flush failed (server kept alive to preserve data; pass --force to discard): {e}",
                            exit_code=5,
                            reason="unmount_flush_failed",
                        ) from e
                    # F-05: Server died during flush (not fenced) -> clean up dead mount, but MUST NOT return rc=0!
                    unmount_flush_err = e

        actual_mnt = st.get("mnt")
        sudo_mount = bool(st.get("sudo_mount", False))
        if actual_mnt:
            lib.unmount_fuse(actual_mnt, use_sudo=sudo_mount, expected_mount_id=st.get("mount_id"))

        # Stop FUSE client first while server is alive, then do a final flush for any last writeback!
        lib.terminate_pid(st.get("mnt_pid"), timeout=5.0, expected_starttime=st.get("mnt_starttime"), use_sudo=sudo_mount)
        if not fenced and cpath and os.path.exists(cpath) and lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
            try:
                lib.zerofs_flush(cfg["zerofs_bin"], cpath, binding=binding, timeout=20.0)
                flushed = True
            except Exception as e:
                fenced = fenced or lib.check_fenced_in_log(st.get("srv_log", "")) or _confirm_s3_fenced()
                if not force_unmount and not fenced:
                    if lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
                        # Keep zerofs server, rpc socket, config, and watchdog alive so unflushed data can still be flushed on retry!
                        st["status"] = "flush_failed"
                        st["desired_mounted"] = False
                        lib.write_json_atomic(spath, st)
                        raise GrailError(
                            f"Unmount aborted: post-unmount zerofs flush failed (server kept alive to preserve data; retry unmount or pass --force): {e}",
                            exit_code=5,
                            reason="unmount_flush_failed",
                        ) from e
                    # F-05: Server died during post-unmount flush (not fenced) -> clean up dead mount, but MUST NOT return rc=0!
                    unmount_flush_err = e
        if fenced and lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
            try:
                os.kill(int(st["srv_pid"]), signal.SIGKILL)
            except OSError:
                pass
        else:
            lib.terminate_pid(st.get("srv_pid"), timeout=5.0, expected_starttime=st.get("srv_starttime"))

        # Now stop watchdog after srv_pid exited so otrace drains all trailing shutdown ops to r2_usage.json
        if st.get("watchdog_pid"):
            lib.terminate_pid(st["watchdog_pid"], timeout=4.0, expected_starttime=st.get("watchdog_starttime"))

        lib.require_retired(st, timeout=0.75)
        _unm_inodes = st.get("runtime_file_inodes") or {}
        for sp in (st.get("sock_9p"), st.get("sock_rpc"), cpath):
            if sp:
                lib.unlink_if_inode_matches(sp, _unm_inodes.get(sp), allow_if_unknown=False)
        if cpath:
            _clink = os.path.join(os.path.dirname(cpath), "zerofs.toml")
            lib.unlink_compat_symlink_if_ours(_clink, os.path.basename(cpath))

        # Clean up per-epoch cache-e* directory on clean unmount so runtime_dir does not leak
        cdir = st.get("cache_dir", "")
        rdir = os.path.join(cfg["runtime_dir"], "workspaces", dataset_id)
        if cdir and os.path.isdir(cdir) and os.path.basename(cdir).startswith("cache-e") and os.path.dirname(os.path.abspath(cdir)) == os.path.abspath(rdir):
            shutil.rmtree(cdir, ignore_errors=True)

        if unmount_flush_err is not None:
            st["status"] = "flush_failed"
            st["unmounted_at"] = lib.now_iso()
            lib.write_json_atomic(spath, st)
            raise GrailError(
                f"Unmount cleaned dead mount but flush failed (server exited during flush): {unmount_flush_err}",
                exit_code=5,
                reason="unmount_flush_failed",
            ) from unmount_flush_err

        # An explicit unmount supersedes even a CAS interrupted before state publication.
        with contextlib.suppress(FileNotFoundError):
            os.unlink(os.path.join(os.path.dirname(spath), "promote_handover.json"))
        st["status"] = "unmounted"
        st["unmounted_at"] = lib.now_iso()
        for _fk in ("fenced_reason", "fenced_by_owner", "fenced_by_epoch", "fenced_at", "takeover_hook_result", "lease_expired_at", "remount_required"):
            st.pop(_fk, None)
        lib.write_json_atomic(spath, st)

    _emit({
        "ok": True,
        "dataset": dataset_id,
        "unmounted": True,
        "flushed": flushed,
        "epoch": local_epoch,
        "mount_path": st.get("public_mnt") or actual_mnt,
    }, cfg)
    return 0


def _reconcile_profile_cfg(cfg: Dict[str, Any], ds: Dict[str, Any], st: Optional[Dict[str, Any]], args) -> Dict[str, Any]:
    """Keep the previously selected profile when autostarting, if config does not override it."""
    if not st or not st.get("sync_profile") or "sync_profile" in ds:
        return cfg
    raw = _load_raw_config(getattr(args, "config", None))
    if "sync_profile" in raw:
        return cfg
    saved = st["sync_profile"]
    if saved not in ("default", "mirror") or saved == cfg.get("sync_profile", "default"):
        return cfg
    out = dict(cfg)
    out["sync_profile"] = saved
    out["ignore_fsync"] = saved == "mirror"
    if "flush_secs" not in ds and "flush_secs" not in raw:
        out["flush_secs"] = 300 if saved == "mirror" else 10
    return out



def _recover_pitr_handover_if_enabled(cfg: Dict[str, Any], ds: Dict[str, Any], dataset_id: str) -> None:
    """If PITR is on, finish an abandoned ring handover. No S3 calls when PITR is off."""
    if not _is_pitr_enabled(ds) or not _pitr_available():
        return
    try:
        _ring_store(cfg, dataset_id).recover_abandoned_handover()
    except Exception as exc:
        print(f"[grailctl] WARN pitr_handover_recover_failed dataset={dataset_id}: {exc}", file=sys.stderr)


PITR_RING_AHEAD_RC = 8
PITR_CHECK_FAILED_RC = 6
PITR_TIMEOUT_RC = 9
PITR_NOT_INITIALIZED_RC = 10


class _PitrHealthProblem(Exception):
    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def _configured_dataset_ids(raw: Dict[str, Any]) -> List[str]:
    datasets = raw.get("datasets") or []
    if isinstance(datasets, dict):
        return [str(k) for k in datasets]
    if isinstance(datasets, list):
        return [str(d["id"]) for d in datasets if isinstance(d, dict) and d.get("id")]
    return []


def _monitor_config(raw, r2_file, r2, ds, ds_id) -> Dict[str, Any]:
    candidates = []
    if "GRAIL_R2_PREFIX" in os.environ:
        candidates.append(("GRAIL_R2_PREFIX", os.environ["GRAIL_R2_PREFIX"]))
    for label, obj in (("dataset prefix", ds), ("r2.prefix", r2), ("r2 config prefix", r2_file)):
        if "prefix" in obj:
            candidates.append((label, obj["prefix"]))
    prefix_error = None
    if candidates:
        label, value = candidates[0]
        if not isinstance(value, str) or not value.strip().strip("/"):
            prefix_error = f"{label} is empty or invalid"

    datasets = raw.get("datasets") or []
    items = list(datasets.values()) if isinstance(datasets, dict) else datasets if isinstance(datasets, list) else []
    any_pitr = any(isinstance(item, dict) and _is_pitr_enabled(item) for item in items)
    return {
        "known": bool(ds_id) and str(ds_id) in _configured_dataset_ids(raw),
        "inventory": "datasets" in raw,
        "any_pitr": any_pitr,
        "prefix_error": prefix_error,
    }


def _pitr_metadata(cfg) -> Dict[str, Any]:
    import datetime
    return {
        "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "checked_by": {"host_id": cfg.get("host_id"), "hostname": os.uname().nodename, "pid": os.getpid()},
    }


def _base_pitr_health(cfg, dataset_id) -> Dict[str, Any]:
    return {
        "dataset": dataset_id, "ok": False, "healthy": False, "checked": True,
        "alert": True, "reason": None, "message": "",
        "ring_owner_epoch": None, "owner_epoch": None, "owner": None, "exit_code": 0,
        **_pitr_metadata(cfg),
    }


def _set_pitr_error(health, reason, detail, rc=None):
    health.update({
        "ok": False, "healthy": False, "alert": True, "reason": reason,
        "message": f"{reason}: {detail}",
        "exit_code": rc or PITR_CHECK_FAILED_RC,
    })


def _unknown_dataset_health(cfg, dataset_id) -> Dict[str, Any]:
    h = _base_pitr_health(cfg, dataset_id)
    h["checked"] = False
    if not dataset_id:
        _set_pitr_error(h, "dataset_missing", "no dataset specified or configured", 2)
    elif not _safe_dataset_id(dataset_id):
        _set_pitr_error(h, "dataset_unknown", f"invalid dataset id {dataset_id!r}", 2)
    else:
        _set_pitr_error(h, "dataset_unknown", f"dataset {dataset_id!r} is not listed in the configuration", 2)
    return h


def _has_pitr_marker(cfg, dataset_id) -> bool:
    if not _safe_dataset_id(dataset_id):
        return False
    d = os.path.dirname(_state_path(cfg, dataset_id))
    return os.path.isfile(os.path.join(d, "pitr-enabled.json"))


def _report_unknown_dataset(cfg, dataset_id) -> bool:
    m = cfg.get("_monitor_config") or {}
    if m.get("known", True):
        return False
    return bool(m.get("any_pitr") or _has_pitr_marker(cfg, dataset_id))


def _ambiguous_instance(spath, cfg):
    """An observed healthy backend cannot supply missing identity for an old instance."""
    state = lib.read_json_safe(spath)
    return (isinstance(state, dict) and (state.get("srv_pid") or state.get("mount_id"))
            and not _matches_backend(state, cfg)
            and _matches_backend(state, cfg, partial=True))


def _check_pitr_epochs(cfg: Dict[str, Any], dataset_id: str, update_state: bool = False,
                       persist: bool = True, owner_observation=None, reset_generation=None) -> Dict[str, Any]:
    """Read-only S3 check. Reads ring first, then owner, so a completed handover is not reported as a mismatch."""
    m = cfg.get("_monitor_config") or {}
    if not _safe_dataset_id(dataset_id) or not m.get("known", True):
        h = _unknown_dataset_health(cfg, dataset_id)
        print(f"[grailctl] ALERT {h['message']}", file=sys.stderr)
        return h

    health = _base_pitr_health(cfg, dataset_id)
    spath = _state_path(cfg, dataset_id)
    directory = os.path.dirname(spath)
    # All confirmation samples belong to the generation of the first observation.
    with lib.state_write_lock(spath, create=False):
        health["_reset_generation"] = (_reset_generation(directory) if reset_generation is None
                                       else reset_generation)
    previous = lib.read_json_safe(os.path.join(directory, "pitr-health.json"))
    previous = previous if isinstance(previous, dict) else {}
    backend = _storage_identity(cfg)
    binding_path = os.path.join(directory, "pitr-storage.json")
    binding = lib.read_json_safe(binding_path)
    invalid_binding = os.path.exists(binding_path) and (
        not isinstance(binding, dict)
        or not binding
        or any(not binding.get(k) for k in ("s3_endpoint", "s3_bucket", "s3_prefix"))
    )
    binding = binding if isinstance(binding, dict) else {}
    # Diagnostic health output is not a storage binding. Preserve only a legacy successful binding.
    ambiguous = not binding and _ambiguous_instance(spath, cfg)
    if not binding and not ambiguous and previous.get("ok") is True and isinstance(previous.get("backend"), dict):
        binding = previous["backend"]
    if binding:
        health["_trusted_binding"] = True
        health["backend"] = dict((k, binding[k]) for k in ("s3_endpoint", "s3_bucket", "s3_prefix") if k in binding)

    try:
        if invalid_binding:
            _set_pitr_error(health, "pitr_check_failed",
                            f"invalid {binding_path}; verify the configured storage and run grailctl pitr-reset-storage --dataset {dataset_id}")
            health["checked"] = False
        elif ambiguous:
            _set_pitr_error(health, "unproven_backend",
                            f"cannot identify the recorded instance's storage for {dataset_id}")
            health["checked"] = False
        elif m.get("prefix_error") or not backend["s3_prefix"]:
            _set_pitr_error(health, "prefix_empty",
                            f"{m.get('prefix_error') or 'storage prefix is empty'} (dataset={dataset_id})", 2)
            health["checked"] = False
        else:
            local = lib.read_json_safe(spath)
            marker = lib.read_json_safe(os.path.join(directory, "pitr-enabled.json"))
            intent = lib.read_json_safe(os.path.join(directory, "pitr-intent.json"))
            recorded = [
                ("state.json", local),
                ("pitr-enabled.json", marker),
                ("pitr-storage.json", binding),
                ("pitr-intent.json", intent),
            ]
            for source, rec in recorded:
                if not isinstance(rec, dict) or not rec:
                    continue
                for key, current in backend.items():
                    if key not in rec or rec[key] is None:
                        continue
                    saved = rec[key]
                    if key == "s3_endpoint":
                        saved = str(saved).rstrip("/")
                    elif key == "s3_prefix":
                        saved = str(saved).strip("/")
                    if saved != current:
                        reason = "prefix_changed" if key == "s3_prefix" else "backend_changed"
                        _set_pitr_error(health, reason,
                                        f"{source} records {key}={saved!r}, but configuration uses {current!r} (dataset={dataset_id})", 2)
                        health["checked"] = False
                        break
                if health["reason"]:
                    break

        if not health["reason"]:
            if not _pitr_available():
                raise GrailError(f"PITR library unavailable: {_PITR_IMPORT_ERR}", exit_code=3, reason="pitr_unavailable")
            if cfg.get("master_key"):
                ps = _make_pitr_store(cfg, dataset_id, check_epoch=False)
            else:
                if not (cfg["s3_endpoint"] and cfg["bucket"] and cfg["access_key"] and cfg["secret_key"]):
                    raise GrailError("Missing S3/R2 endpoint, bucket, or credentials for PITR", exit_code=3, reason="missing_credentials")
                client = _dataset_client(cfg, dataset_id)
                ps = pitr_lib.PitrStore(
                    s3=pitr_lib.MeteredS3(client), base_prefix=cfg["prefix"], dataset=dataset_id,
                    master_key="check-only", host_id=cfg["host_id"], epoch_store=None,
                )
            epstore = _make_epoch_store(cfg, dataset_id)

            def read_object(key):
                st, _, data = ps.s3.get(key)
                if st == 404:
                    if b"NoSuchBucket" in (data or b""):
                        raise _PitrHealthProblem("bucket_missing", f"bucket {cfg.get('bucket')!r} does not exist (dataset={dataset_id})")
                    return None
                if not (200 <= st < 300):
                    raise pitr_lib.PitrError(f"Failed to read {key} (HTTP {st})")
                obj = json.loads(data.decode("utf-8"))
                if not isinstance(obj, dict):
                    raise ValueError(f"Invalid JSON object in {key}")
                return obj

            ring = read_object(ps.ring_key())
            owner = read_object(epstore.owner_key(dataset_id))
            parsed = lib.parse_valid_owner_record(owner) if owner is not None else None
            if owner is not None and parsed is None:
                raise ValueError(f"Invalid owner.json record for '{dataset_id}'")
            if parsed is not None and owner_observation is not None:
                owner_observation.update(owner)
            owner_ep = parsed[1] if parsed is not None else 0
            health["owner_epoch"] = owner_ep if owner is not None else None
            health["owner"] = parsed[0] if parsed is not None else None
            if ring is not None:
                warns = [] if pitr_lib.verify_canonical_sha256(ring) else ["ring.json envelope sha256 mismatch"]
                ps._assert_ring_intact(ring, warns, "pitr health check")
            ring_ep = pitr_lib.PitrStore._ring_owner_epoch(ring)
            health["ring_owner_epoch"] = ring_ep if ring is not None else None
            location = f"dataset={dataset_id}, prefix={cfg['prefix']}"
            if ring is not None and owner is not None:
                health["backend"] = dict(backend)

            if ring is None and owner is None:
                migration = lib.read_json_safe(os.path.join(directory, "pitr-migration.json"))
                previously = bool(
                    local or binding
                    or (isinstance(marker, dict) and (marker.get("s3_prefix") or marker.get("initialized")))
                    or (isinstance(migration, dict) and migration.get("initialized"))
                    or (isinstance(intent, dict) and intent.get("s3_prefix"))
                )
                if previously:
                    _set_pitr_error(health, "prefix_empty",
                                    f"neither ring.json nor owner.json exists for a previously initialized dataset ({location}); check the storage prefix")
                else:
                    health.update({
                        "ok": False, "healthy": False, "alert": True,
                        "status": "not_initialized", "reason": "not_initialized", "initialized": False,
                        "message": f"not_initialized: dataset '{dataset_id}' has not been promoted ({location}); run preflight, then promote to initialize it",
                        "exit_code": PITR_NOT_INITIALIZED_RC,
                    })
            elif owner is None:
                _set_pitr_error(health, "owner_missing",
                                f"owner.json does not exist ({location}, ring owner_epoch={ring_ep}); run promote to catch up")
            elif ring is None:
                _set_pitr_error(health, "ring_missing",
                                f"PITR ring.json does not exist ({location}); create PITR history with promote or history snapshot")
            elif ring_ep > owner_ep:
                health.update({
                    "reason": "ring_epoch_ahead",
                    "message": (
                        f"ring_epoch_ahead: run promote to catch up owner.json "
                        f"(dataset={dataset_id}, ring owner_epoch={ring_ep}, owner.json epoch={owner_ep}); "
                        "PITR snapshots and pruning are blocked"
                    ),
                    "exit_code": PITR_RING_AHEAD_RC,
                })
            else:
                health.update({
                    "ok": True, "healthy": True, "alert": False,
                    "reason": "ok", "message": "PITR ring and owner.json epochs are consistent",
                })
    except _PitrHealthProblem as exc:
        _set_pitr_error(health, exc.reason, str(exc))
    except Exception as exc:
        _set_pitr_error(health, "pitr_check_failed",
                        f"could not verify PITR epochs for {dataset_id}: {lib.redact_secrets(str(exc), cfg)}")

    health.update(_pitr_metadata(cfg))
    if persist:
        _persist_pitr_health(cfg, dataset_id, health, update_state=update_state)
    else:
        if health.pop("_trusted_binding", False):
            # Preserve a legacy binding even if this check subsequently fails.
            _preserve_legacy_binding(cfg, dataset_id, health)
    return health


def _preserve_legacy_binding(cfg, dataset_id, health):
    spath = _state_path(cfg, dataset_id)
    bpath = os.path.join(os.path.dirname(spath), "pitr-storage.json")
    try:
        with lib.state_write_lock(spath):
            if not _generation_matches(os.path.dirname(spath), health.get("_reset_generation"), cfg):
                return
            if not os.path.exists(bpath) and not _ambiguous_instance(spath, cfg) and isinstance(health.get("backend"), dict):
                lib.write_json_atomic(bpath, dict(health["backend"]))
    except OSError as exc:
        print(f"[grailctl] WARN pitr_health_persist_failed dataset={dataset_id}: {exc}", file=sys.stderr)


def _persist_pitr_health(cfg, dataset_id, health, update_state=False, confirm_migration=False):
    if not _safe_dataset_id(dataset_id):
        return
    spath = _state_path(cfg, dataset_id)
    hpath = os.path.join(os.path.dirname(spath), "pitr-health.json")
    health["health_path"] = hpath
    trusted_binding = health.pop("_trusted_binding", False)
    try:
        directory = os.path.dirname(spath)
        expected_generation = health.pop("_reset_generation", None)
        if health.get("reason") == "not_initialized" and not os.path.isdir(directory):
            return
        with lib.state_write_lock(spath):
            if not _generation_matches(directory, expected_generation, cfg):
                health.pop("status", None)
                _set_pitr_error(health, "storage_reset_changed", "storage reset during check, retry pitr-check")
                return
            if isinstance(health.get("backend"), dict) and (
                    health.get("reason") in ("ok", "transient_mismatch", "ring_epoch_ahead")
                    or trusted_binding):
                bpath = os.path.join(directory, "pitr-storage.json")
                if not os.path.exists(bpath):
                    if _ambiguous_instance(spath, cfg):
                        _set_pitr_error(health, "unproven_backend",
                                        f"cannot identify the recorded instance's storage for {dataset_id}")
                        return
                    lib.write_json_atomic(bpath, dict(health["backend"]))
                if confirm_migration:
                    mpath = os.path.join(directory, "pitr-migration.json")
                    migration = lib.read_json_safe(mpath)
                    if isinstance(migration, dict) and not migration.get("verified"):
                        if health.get("reason") in ("ok", "transient_mismatch"):
                            migration["verified"] = True
                            migration.pop("repair", None)
                        elif health.get("reason") == "ring_epoch_ahead" and health.get("confirmed"):
                            migration["repair"] = _repair_observation(health)
                        lib.write_json_atomic(mpath, migration)
            stored = dict(health)
            if stored.get("reason") == "not_initialized":
                stored["alert"] = False
            lib.write_json_atomic(hpath, stored)
            if update_state and os.path.exists(spath):
                st = lib.read_state_strict(spath)
                if st:
                    old = st.get("pitr_health")
                    if health["alert"] or old is not None:
                        if health["alert"]:
                            st["pitr_health"] = dict(health)
                        else:
                            st.pop("pitr_health", None)
                        lib._write_json_atomic(spath, st)
    except (OSError, ValueError) as exc:
        print(f"[grailctl] WARN pitr_health_persist_failed dataset={dataset_id}: {exc}", file=sys.stderr)
    if health["alert"]:
        level = "INFO" if health.get("reason") == "not_initialized" else "ALERT"
        print(f"[grailctl] {level} {health['message']}", file=sys.stderr)


def _pitr_health_rc(items) -> int:
    if any(h.get("reason") == "ring_epoch_ahead" for h in items):
        return PITR_RING_AHEAD_RC
    problems = [h for h in items if h.get("alert")]
    if problems:
        if all(h.get("reason") == "not_initialized" for h in problems):
            return PITR_NOT_INITIALIZED_RC
        return PITR_CHECK_FAILED_RC
    return 0


def _pitr_summary_reason(items) -> str:
    alerts = [h for h in items if h.get("alert") and h.get("reason") != "not_initialized"]
    if not alerts and any(h.get("reason") == "not_initialized" for h in items):
        return "not_initialized"
    if any(h.get("reason") == "ring_epoch_ahead" for h in alerts):
        return "ring_epoch_ahead"
    if alerts:
        return alerts[0].get("reason") or "pitr_check_failed"
    if any(h.get("transient_mismatch") for h in items):
        return "transient_mismatch"
    return "ok"
def cmd_pitr_check(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Read-only fleet health check for ring/owner epoch mismatches (0 Class A)."""
    confirm = int(getattr(args, "confirm", 3))
    interval = float(getattr(args, "interval", 10.0))
    if confirm < 1:
        raise GrailError("--confirm must be an integer >= 1", exit_code=2, reason="invalid_args")
    if not math.isfinite(interval) or interval < 0:
        raise GrailError("--interval must be a finite number >= 0", exit_code=2, reason="invalid_args")

    if args.dataset is not None:
        ids = [args.dataset]
    else:
        raw = _load_raw_config(getattr(args, "config", None))
        ids = _configured_dataset_ids(raw)
        wroot = os.path.join(cfg["registry_dir"], "workspaces")
        if os.path.isdir(wroot):
            for d in sorted(os.listdir(wroot)):
                if d not in ids and os.path.isdir(os.path.join(wroot, d)):
                    ids.append(d)
        if not ids:
            raise GrailError("dataset_missing: no datasets to check; pass --dataset or configure datasets",
                             exit_code=2, reason="dataset_missing")

    results = []
    pending = {}
    for idx, dsid in enumerate(ids):
        if not _safe_dataset_id(dsid):
            h = _unknown_dataset_health(cfg, dsid)
            results.append(h)
            print(f"[grailctl] ALERT {h['message']}", file=sys.stderr)
            continue
        c, d = _resolve_config(args, dataset_override=dsid)
        if not c.get("_monitor_config", {}).get("known", False):
            h = _unknown_dataset_health(c, dsid)
            results.append(h)
            print(f"[grailctl] ALERT {h['message']}", file=sys.stderr)
            continue
        if not _is_pitr_enabled(d) and not getattr(args, "include_pitr_off", False):
            results.append({
                "dataset": dsid, "ok": True, "healthy": True, "checked": False,
                "skipped": "pitr_off", "alert": False, "reason": "pitr_off",
                "message": "skipped: pitr_off; no S3 requests made (use --include-pitr-off to check an existing ring)",
                "exit_code": 0,
            })
            continue
        if c.get("backend") == "zfs":
            _zd = os.path.dirname(_state_path(c, dsid))
            _zgen = _reset_generation(_zd)
            h = _zfs_pitr_check_dataset(c, dsid)
            h["_reset_generation"] = _zgen
            h["checks"] = 1
            results.append(h)
            if h.get("alert"):
                print(f"[grailctl] ALERT {h['message']}", file=sys.stderr)
            _persist_pitr_health(c, dsid, h, confirm_migration=True)
            continue
        h = _check_pitr_epochs(c, dsid, persist=False)
        h["checks"] = 1
        results.append(h)
        if h.get("reason") == "ring_epoch_ahead" and confirm > 1:
            pending[idx] = c
        else:
            if h.get("reason") == "ring_epoch_ahead":
                h["confirmed"] = True
            _persist_pitr_health(c, dsid, h, confirm_migration=True)

    for attempt in range(2, confirm + 1):
        if not pending:
            break
        time.sleep(interval)
        for idx in list(pending):
            c = pending[idx]
            h = _check_pitr_epochs(c, ids[idx], persist=False,
                                   reset_generation=results[idx]["_reset_generation"])
            if h.get("reason") == "not_initialized":
                # A pending mismatch proves both objects existed on the first sample.
                h.pop("status", None)
                h.pop("initialized", None)
                _set_pitr_error(h, "prefix_empty", f"ring.json and owner.json disappeared during confirmation (dataset={ids[idx]})")
            h["checks"] = attempt
            results[idx] = h
            if h.get("reason") == "ring_epoch_ahead":
                if attempt == confirm:
                    h["confirmed"] = True
                    del pending[idx]
            else:
                del pending[idx]
                if not h.get("alert"):
                    h["transient_mismatch"] = True
                    h["reason"] = "transient_mismatch"
                    h["notes"] = ["transient_mismatch"]
                    h["message"] = (
                        f"transient_mismatch: epoch mismatch disappeared on check {attempt} of {confirm} "
                        f"(dataset={ids[idx]})"
                    )
            if idx not in pending:
                _persist_pitr_health(c, ids[idx], h, confirm_migration=True)

    rc = _pitr_health_rc(results)
    alerts = [h for h in results if h.get("alert")]
    # Unknown datasets are configuration errors. Retain the generic failure code
    # when other, different PITR failures are also present.
    if any(h.get("reason") in ("dataset_unknown", "dataset_missing") for h in alerts) and all(
        h.get("reason") in ("dataset_unknown", "dataset_missing", "not_initialized") for h in alerts
    ):
        rc = 2
    transient = [h for h in results if h.get("transient_mismatch")]
    if alerts:
        message = "; ".join(h["message"] for h in alerts)
    elif transient:
        message = "; ".join(h["message"] for h in transient)
    else:
        message = "PITR check passed"
    payload: Dict[str, Any] = {
        "ok": rc == 0,
        "healthy": rc == 0,
        "alert": any(h.get("reason") != "not_initialized" for h in alerts),
        "reason": _pitr_summary_reason(results),
        "message": message,
        "exit_code": rc,
        "host_id": cfg["host_id"],
        "datasets": results,
    }
    if rc == PITR_NOT_INITIALIZED_RC:
        payload["status"] = "not_initialized"
    if transient:
        payload["transient_mismatch"] = True
        payload["notes"] = ["transient_mismatch"]
    if results and all(h.get("skipped") == "pitr_off" for h in results):
        payload["skipped"] = "pitr_off"
        payload["message"] = "PITR is disabled for all selected datasets"
    if args.dataset is not None:
        payload["dataset"] = args.dataset
        payload["pitr_health"] = results[0]
    if _pitr_deadline["active"]:
        signal.setitimer(signal.ITIMER_REAL, 0)
    _emit(payload, cfg)
    return rc


def _record_promoted_storage(cfg, dataset_id, pitr_enabled):
    if not _safe_dataset_id(dataset_id):
        return
    spath = _state_path(cfg, dataset_id)
    mpath = os.path.join(os.path.dirname(spath), "pitr-migration.json")
    if not pitr_enabled and not os.path.exists(mpath):
        return
    bpath = os.path.join(os.path.dirname(spath), "pitr-storage.json")
    with lib.state_write_lock(spath):
        if pitr_enabled and not os.path.exists(bpath):
            state = lib.read_json_safe(spath)
            if isinstance(state, dict) and state.get("s3_prefix"):
                backend = {
                    "s3_endpoint": str(state.get("s3_endpoint") or "").rstrip("/"),
                    "s3_bucket": state.get("s3_bucket"),
                    "s3_prefix": str(state.get("s3_prefix") or "").strip("/"),
                }
                lib.write_json_atomic(bpath, backend)
        migration = lib.read_json_safe(mpath)
        if isinstance(migration, dict) and migration.get("verified") and not migration.get("desired_mounted"):
            # Explicit activation retires the old unmount intent. Keep initialized history.
            migration["desired_mounted"] = True
            migration["activated"] = True
            lib.write_json_atomic(mpath, migration)



def _workspace_process_alive(spath: str, dataset_id: str, cfg: Dict[str, Any]) -> bool:
    needles = [os.path.abspath(spath)]
    runtime = cfg.get("runtime_dir") or ""
    if runtime:
        needles.append(os.path.abspath(os.path.join(runtime, "workspaces", dataset_id)))
    for name in os.listdir("/proc"):
        if not name.isdigit() or int(name) == os.getpid():
            continue
        try:
            with open(f"/proc/{name}/cmdline", "rb") as f:
                cmd = os.fsdecode(f.read()).split("\0")
        except OSError:
            continue
        if any(arg == n or arg.startswith(n + os.sep) for n in needles for arg in cmd):
            return True
    return False


def _bump_reset_generation(directory: str) -> int:
    generation = _reset_generation(directory) + 1
    lib.write_json_atomic(os.path.join(directory, "pitr-reset-gen.json"), {"generation": generation})
    return generation


def cmd_pitr_reset_storage(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Forget local storage bindings for an unmounted dataset. Does not change or read S3."""
    dataset_id = args.dataset
    if not _safe_dataset_id(dataset_id) or not (cfg.get("_monitor_config") or {}).get("known", False):
        raise GrailError(f"dataset_unknown: dataset {dataset_id!r} is not listed in the configuration",
                         exit_code=2, reason="dataset_unknown")
    spath = _state_path(cfg, dataset_id)
    directory = os.path.dirname(spath)
    with lib.workspace_lock(cfg["registry_dir"], dataset_id):
        with lib.state_write_lock(spath):
            state = lib.read_state_strict(spath) if os.path.exists(spath) else {}
            live = []
            for name, pid, started in (
                ("server", "srv_pid", "srv_starttime"),
                ("mount", "mnt_pid", "mnt_starttime"),
                ("watchdog", "watchdog_pid", "watchdog_starttime"),
            ):
                if state.get(pid) and lib.pid_matches(state.get(pid), state.get(started)):
                    live.append(name)
            stale_mounts = []
            candidates = []
            for mnt in (state.get("mnt"), state.get("public_mnt"),
                        os.path.join(cfg.get("mount_root") or "", dataset_id),
                        os.path.join(cfg.get("runtime_dir") or "", "workspaces", dataset_id, "mnt")):
                if mnt and mnt not in candidates:
                    candidates.append(mnt)
            processes_alive = bool(live)
            if not state:
                processes_alive = processes_alive or _workspace_process_alive(spath, dataset_id, cfg)
                if processes_alive:
                    live.append("process")
            for mnt in candidates:
                # A disconnected FUSE mount can make lexists()/stat fail with ENOTCONN.
                # mountinfo still lists it, so consult that directly.
                info = lib.get_mount_info(mnt, strict=True)
                if not info:
                    continue
                if (processes_alive or not lib.is_fuse_mounted(mnt, info["mount_id"])
                        or not lib.mount_disconnected(mnt)):
                    live.append("filesystem")
                    break
                stale_mounts.append((mnt, info.get("mount_id")))
            if live:
                raise GrailError(
                    f"Cannot reset storage for '{dataset_id}' while active ({', '.join(live)}); unmount it first",
                    exit_code=5, reason="storage_reset_requires_unmount",
                )
            if os.path.islink(directory):
                raise GrailError(
                    f"Refusing to reset storage through symlinked workspace directory {directory}",
                    exit_code=2, reason="symlink_workspace",
                )
            for mnt, mount_id in stale_mounts:
                try:
                    detached = lib.unmount_fuse(
                        mnt, lazy_only=True, use_sudo=bool(state.get("sudo_mount", False)),
                        expected_mount_id=int(mount_id) if mount_id is not None else None,
                    )
                except Exception as exc:
                    raise GrailError(
                        f"Cannot detach stale mount {mnt} for '{dataset_id}': {exc}",
                        exit_code=6, reason="stale_mount_cleanup_failed",
                    ) from exc
                if not detached or lib.get_mount_info(mnt, strict=True):
                    raise GrailError(
                        f"Stale mount {mnt} for '{dataset_id}' is still attached",
                        exit_code=6, reason="stale_mount_cleanup_failed",
                    )
            lib.require_retired(state)
            backup = os.path.join(directory, f"storage-reset-{time.time_ns()}")
            os.makedirs(backup, mode=0o700, exist_ok=True)
            moved = []
            mpath = os.path.join(directory, "pitr-migration.json")
            old = lib.read_json_safe(mpath) or {}
            if os.path.exists(mpath):
                # Save the old barrier without ever removing it from the workspace.
                shutil.copyfile(mpath, os.path.join(backup, "pitr-migration.json"))
                moved.append("pitr-migration.json")
            initialized = bool(state or old.get("initialized") or any(
                os.path.exists(os.path.join(directory, name))
                for name in ("pitr-storage.json", "pitr-enabled.json")))
            generation = _bump_reset_generation(directory)
            lib.write_json_atomic(mpath, {
                "dataset": dataset_id, "generation": generation, "verified": False,
                "backend": _storage_identity(cfg),
                "desired_mounted": bool(state.get("desired_mounted", old.get("desired_mounted"))),
                "initialized": initialized,
            })
            for name in ("state.json", "pitr-storage.json", "pitr-enabled.json", "pitr-health.json",
                         "promote_handover.json", "pitr-intent.json"):
                src = os.path.join(directory, name)
                if os.path.exists(src):
                    os.replace(src, os.path.join(backup, name))
                    moved.append(name)
            if _is_pitr_enabled(ds):
                lib.write_json_atomic(os.path.join(directory, "pitr-enabled.json"), {
                    "dataset": dataset_id, "initialized": initialized,
                })
    _emit({
        "ok": True, "action": "pitr-reset-storage", "dataset": dataset_id,
        "backup": backup, "reset_files": moved,
        "configured_storage": {
            "s3_endpoint": cfg.get("s3_endpoint"), "s3_bucket": cfg.get("bucket"),
            "s3_prefix": cfg.get("prefix"),
        },
        "message": "Local storage binding reset; S3 was not changed. Run pitr-check to verify and bind the configured storage.",
    }, cfg)
    return 0


def _apply_reconcile_pitr_health(cfg, dataset_id, actions, start):
    health = _check_pitr_epochs(cfg, dataset_id, update_state=True)
    new = [a for a in actions[start:] if a.get("dataset") == dataset_id]
    if not new:
        actions.append({"dataset": dataset_id, "action": "pitr_checked"})
        new = [actions[-1]]
    for a in new:
        a["pitr_health"] = dict(health)
        if health["alert"]:
            if a.get("action") == "healthy":
                a["action"] = "unhealthy"
            a["healthy"] = False
            a.setdefault("reason", health["reason"])
            a.setdefault("message", health["message"])
    return health


_DEFAULT_RECONCILE_PARALLEL = 3


def _reconcile_workers(args, sdir, target_ids):
    """Choose parallel restart only for independent datasets with spare capacity."""
    sequential = (1, [])
    requested = getattr(args, "parallel", None)
    if (requested == 1 or args.dataset is not None or not args.autostart
            or len(target_ids) < 2):
        return sequential
    try:
        candidates = []
        for dsid in target_ids:
            _validate_dataset_id(dsid)
            spath = os.path.join(sdir, "workspaces", dsid, "state.json")
            st = lib.read_json_safe(spath)
            if not isinstance(st, dict) or not st.get("desired_mounted"):
                continue
            if lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")):
                continue
            candidates.append(dsid)
        if len(candidates) < 2:
            return sequential

        configs = {}
        needs_pitr = False
        urls = []
        paths = []
        for dsid in candidates:
            c, d = _resolve_config(args, dataset_override=dsid)
            if c["registry_dir"] != sdir:
                return sequential
            configs[dsid] = c
            needs_pitr = needs_pitr or _is_pitr_enabled(d)
            url = lib.workspace_s3_url(c, dsid).rstrip("/")
            identity = (str(c.get("s3_endpoint", "")).rstrip("/"), str(c.get("bucket", "")))
            remote = identity + (url,)
            for prev in urls:
                if prev[:2] == remote[:2] and (
                    prev[2] == url or prev[2].startswith(url + "/") or url.startswith(prev[2] + "/")
                ):
                    return sequential
            urls.append(remote)
            local = [
                os.path.join(sdir, "workspaces", dsid),
                os.path.join(c["runtime_dir"], "workspaces", dsid),
                os.path.join(c["mount_root"], dsid),
            ]
            public = local[-1]
            for path in local:
                if os.path.islink(path):
                    expected = os.path.join(os.path.abspath(c["runtime_dir"]), "workspaces", dsid, "mnt", "data")
                    if path != public or os.readlink(path) != expected:
                        return sequential
                real = (os.path.join(os.path.realpath(os.path.dirname(path)), os.path.basename(path))
                        if path == public else os.path.realpath(path))
                if any(owner != dsid and (real == old or real.startswith(old + os.sep) or old.startswith(real + os.sep))
                       for owner, old in paths):
                    return sequential
                paths.append((dsid, real))

        # Preserve deterministic sequential admission when the whole set may
        # exceed a mount, memory or request budget limit. Admission and budget
        # settings are shared by all datasets in this configuration.
        c = configs[candidates[0]]
        adm = c["admission"]
        active = 0
        wroot = os.path.join(sdir, "workspaces")
        for name in os.listdir(wroot):
            if name in configs:
                continue
            st = lib.read_json_safe(os.path.join(wroot, name, "state.json"))
            if st and lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime")) and lib.is_fuse_mounted(
                st.get("mnt", ""), expected_mount_id=st.get("mount_id")
            ):
                active += 1
        if active + len(candidates) > int(adm["max_mounts"]):
            return sequential
        memory_needed = sum(max(1, int(x["admission"]["per_mount_peak_mib"])) for x in configs.values())
        if lib.read_mem_available_mib() < (
            int(adm["mem_floor_mib"]) + int(adm["safety_reserve_mib"]) + memory_needed
        ):
            return sequential
        bud = c["budget"]
        ust = r2_usage.get_month_usage(
            sdir,
            warn_threshold=int(bud["class_a_warn"]),
            hard_limit=int(bud["class_a_hard_limit"]),
        )
        limit = int(bud["class_a_hard_limit"])
        if limit > 0 and int(ust["total"]["class_a"]) + 300 * len(candidates) >= limit:
            return sequential
        volume_limit = int(bud.get("per_volume_class_a_hard_limit") or 0)
        if volume_limit > 0:
            volumes = ust.get("by_volume") or {}
            for dsid in candidates:
                used = int((volumes.get(dsid) or {}).get("class_a", 0))
                if used + 300 >= volume_limit:
                    return sequential

        if needs_pitr:
            # Finish lazy initialization before worker threads inspect the module.
            _pitr_available()
        cpu = None
        if hasattr(os, "sched_getaffinity"):
            try:
                cpu = len(os.sched_getaffinity(0))
            except OSError:
                cpu = None
        if not cpu:
            cpu = os.cpu_count() or 1
        workers = requested if requested is not None else min(_DEFAULT_RECONCILE_PARALLEL, max(1, cpu))
        workers = min(workers, len(candidates))
        if workers < 2:
            return sequential
        return workers, candidates
    except Exception:
        # The original sequential path reports invalid configuration and state.
        return sequential


def _run_parallel_reconcile(candidates, run, workers):
    """Run each dataset's existing locked reconcile path and join every worker."""
    import queue

    admission = _ParallelAdmission()
    remaining = queue.SimpleQueue()
    for dsid in candidates:
        remaining.put(dsid)
    stopped = threading.Event()
    results = {}
    failures = {}

    def worker():
        _reconcile_parallel.admission = admission
        try:
            while not stopped.is_set():
                try:
                    dsid = remaining.get_nowait()
                except queue.Empty:
                    return
                try:
                    # Each worker owns distinct dataset keys.
                    results[dsid] = run(dsid)
                except Exception as exc:
                    failures[dsid] = exc
                except BaseException as exc:
                    # Stop scheduling immediately on interruption or worker termination.
                    stopped.set()
                    failures[dsid] = exc
                    return
                finally:
                    admission.release(dsid)
        finally:
            _reconcile_parallel.admission = None

    threads = []
    interrupted = None
    try:
        for i in range(workers - 1):
            th = threading.Thread(target=worker, name=f"keelstate-reconcile-{i}")
            try:
                th.start()
            except RuntimeError:
                break
            threads.append(th)
        # The calling thread participates, including when no worker can start.
        worker()
    except BaseException as exc:
        interrupted = exc
        stopped.set()
    finally:
        for th in threads:
            th.join()
    if interrupted is not None:
        raise interrupted
    for dsid in candidates:
        if dsid in failures:
            raise failures[dsid]
    return results


def cmd_reconcile(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Reconcile local registry after restart/VM replacement/watchdog crash.
    - Detects stale idle mounts whose S3 owner moved elsewhere and cleans them up.
    - Respawns dead _watchdog on healthy mounted volumes so metering & fencing protection resume.
    - With --autostart, ONLY remounts datasets (including crash-during-promote) where S3 owner == host_id and epoch matches.
    - NEVER silently steals a volume owned by another host or unowned!
    """
    import copy
    sdir = cfg["registry_dir"]
    wroot = os.path.join(sdir, "workspaces")
    lib.ensure_registry_dir(sdir)
    os.makedirs(wroot, mode=0o700, exist_ok=True)
    target_ids = [args.dataset] if args.dataset is not None else sorted(os.listdir(wroot))

    actions = []
    refused_steal = False
    loop_error = False
    pitr_health_results = []
    def _reconcile_dataset(dsid):
        actions = []
        pitr_health_results = []
        refused_steal = False
        loop_error = False
        for dsid in (dsid,):
            try:
                ds_cfg, ds_raw = _resolve_config(args, dataset_override=dsid)
                monitor = ds_cfg.get("_monitor_config") or {}
                if not monitor.get("known", True) and (
                    monitor.get("inventory") or _report_unknown_dataset(ds_cfg, dsid)
                ):
                    unknown = _unknown_dataset_health(ds_cfg, dsid)
                    print(f"[grailctl] ALERT {unknown['message']}", file=sys.stderr)
                    actions.append({
                        "dataset": dsid, "action": "unhealthy", "healthy": False,
                        "reason": unknown["reason"], "message": unknown["message"],
                        "pitr_health": dict(unknown),
                    })
                    pitr_health_results.append(unknown)
                    continue
                spath = _state_path(ds_cfg, dsid)
                with lib.workspace_lock(sdir, dsid, mode="reconcile") as history_locked:
                    _pitr_action_start = len(actions)
                    _precheck_block = None
                    lock_busy = False
                    try:
                        observed_owner = {}
                        if _is_pitr_enabled(ds_raw):
                            _precheck = _check_pitr_epochs(ds_cfg, dsid, persist=False, owner_observation=observed_owner)
                            if _precheck.get("alert"):
                                _precheck_block = _precheck
                                # Keep state.json byte-for-byte unchanged when the configured storage is wrong.
                                same_storage = _precheck.get("checked") is True and _precheck["reason"] not in (
                                    "not_initialized", "prefix_changed", "backend_changed", "dataset_unknown")
                                _persist_pitr_health(ds_cfg, dsid, _precheck, update_state=same_storage)
                                actions.append({
                                    "dataset": dsid,
                                    "action": "refused_autostart" if args.autostart else "unhealthy",
                                    "healthy": False,
                                    "reason": _precheck["reason"], "message": _precheck["message"],
                                    "blocked": True, "pitr_health": dict(_precheck),
                                })
                                pitr_health_results.append(_precheck)
                                # Do not return here. Local fencing of a deposed writer and
                                # restart of a dead watchdog must still run. Mounts and
                                # remote handover recovery stay blocked below.
                        # The write gate is independent of PITR health. A refusal still
                        # allows local supervision and fencing on a proven backend.
                        if _precheck_block is None:
                            try:
                                _enforce_storage_binding(ds_cfg, dsid)
                            except lib.StorageBindingError as exc:
                                _precheck_block = {"reason": exc.reason, "message": str(exc)}
                                loop_error = True
                                actions.append({"dataset": dsid, "action": "error", "blocked": True,
                                                "healthy": False, "alert": True, "exit_code": exc.exit_code,
                                                **_precheck_block})
                                print(f"[grailctl] ALERT reconcile dataset={dsid}: {exc}", file=sys.stderr)
                        _early_migration = lib.read_json_safe(os.path.join(os.path.dirname(spath), "pitr-migration.json"))
                        _early_migration = _early_migration if isinstance(_early_migration, dict) else {}
                        _early_migration_blocks = bool(_early_migration) and (
                            not _early_migration.get("verified") or not _early_migration.get("desired_mounted")
                        )
                        if history_locked and _precheck_block is None and not _early_migration_blocks:
                            _recover_pitr_handover_if_enabled(ds_cfg, ds_raw, dsid)
                        if os.path.exists(spath):
                            with lib.state_write_lock(spath):
                                st = lib.read_json_safe(spath)
                        else:
                            st = lib.read_json_safe(spath)
                        _reconcile_base = copy.deepcopy(st) if isinstance(st, dict) else {}
                        migration = lib.read_json_safe(os.path.join(os.path.dirname(spath), "pitr-migration.json"))
                        migration = migration if isinstance(migration, dict) else {}
                        migration_blocks_mount = bool(migration) and (
                            not migration.get("verified") or not migration.get("desired_mounted")
                        )
                        if not st:
                            if _precheck_block is not None or migration_blocks_mount:
                                if migration_blocks_mount and _precheck_block is None:
                                    actions.append({
                                        "dataset": dsid,
                                        "action": "refused_autostart" if args.autostart else "unhealthy",
                                        "healthy": False,
                                        "reason": "storage_reset_unverified" if not migration.get("verified") else "not_desired_mounted",
                                        "message": "storage reset requires a successful pitr-check before autostart, and an intentionally unmounted dataset stays unmounted",
                                    })
                                continue
                            if args.dataset and args.autostart:
                                if not history_locked:
                                    raise GrailError(f"History busy for {dsid}, retry autostart", reason="history_busy")
                                store = _make_epoch_store(ds_cfg, dsid)
                                rec, _ = store.get_owner(dsid)
                                if observed_owner and lib.parse_valid_owner_record(observed_owner) != lib.parse_valid_owner_record(rec):
                                    raise GrailError(f"Owner changed during reconcile of {dsid}, retry autostart",
                                                     reason="owner_unconfirmed")
                                if not lib.parse_valid_owner_record(rec) or rec.get("owner") != ds_cfg["host_id"]:
                                    refused_steal = True
                                    actions.append({
                                        "dataset": dsid,
                                        "action": "refused_autostart",
                                        "reason": "owned_by_other_host" if rec else "unowned_requires_promote",
                                        "r2_owner": rec.get("owner") if rec else None,
                                        "r2_epoch": rec.get("epoch") if rec else None,
                                    })
                                else:
                                    # Recover from crash between S3 CAS and first local state.json write
                                    if not ds_cfg["password"]:
                                        raise GrailError(f"Missing ZEROFS_PASSWORD for autostart of '{dsid}'", exit_code=3, reason="missing_credentials")
                                    _check_admission_and_budget(ds_cfg, dsid)
                                    gm = _resolve_guard_mode(ds_cfg["guard_mode"])
                                    res = _mount_internal(
                                        ds_cfg,
                                        dsid,
                                        guard_mode=gm,
                                        epoch=int(rec["epoch"]),
                                        generation=int(rec["generation"]),
                                        store=store,
                                        handover=True,
                                    )
                                    actions.append({"dataset": dsid, "action": "recovered_from_s3_owner", "mount_id": res["mount_id"], "pid": res["pid"]})
                            continue

                        actual_mnt = st.get("mnt", "")
                        srv_alive = lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
                        wd_alive = lib.pid_matches(st.get("watchdog_pid"), st.get("watchdog_starttime"))
                        mounted = lib.is_fuse_mounted(actual_mnt, expected_mount_id=st.get("mount_id")) if actual_mnt else False
                        log_fenced = lib.check_fenced_in_log(st.get("srv_log", ""))

                        # Authoritative S3 check (catches idle volumes fenced by another host before any write!)
                        s3_rec = None
                        s3_checked = False
                        # Health controls mounts. Fencing needs independent, positive proof
                        # that owner.json belongs to the local server's backend.
                        _storage_mismatch = False
                        if _is_pitr_enabled(ds_raw) or _precheck_block or st.get("s3_bucket"):
                            directory = os.path.dirname(spath)
                            binding = lib.read_json_safe(os.path.join(directory, "pitr-storage.json"))
                            if not binding and not srv_alive and not mounted:
                                # First promotion can stop before the server publishes
                                # its backend. Its intent can identify storage for recovery.
                                binding = lib.read_json_safe(os.path.join(directory, "pitr-intent.json"))
                            _storage_mismatch = not (
                                _matches_backend(st, ds_cfg) or
                                (_matches_backend(binding, ds_cfg) and _matches_backend(st, ds_cfg, partial=True))
                            )
                        if (
                            not _storage_mismatch
                            and ds_cfg["s3_endpoint"] and ds_cfg["bucket"] and ds_cfg["access_key"] and ds_cfg["secret_key"]
                        ):
                            try:
                                store = _make_epoch_store(ds_cfg, dsid)
                                s3_rec, _ = store.get_owner(dsid)
                                s3_checked = True
                            except s3_epoch.S3EpochError:
                                s3_checked = False

                        # A failed second GET cannot erase takeover evidence. Never
                        # use a stale observation as permission to start a server.
                        fresh_owner = lib.parse_valid_owner_record(s3_rec)
                        if srv_alive and not _storage_mismatch and observed_owner and not fresh_owner:
                            s3_rec, s3_checked = observed_owner, True
                        s3_fenced = False
                        if s3_checked and st.get("epoch") is not None:
                            # Only a valid record naming a different owner/epoch is a confirmed takeover.
                            # Missing (404) or malformed owner.json is NOT confirmation and must not kill a live server.
                            _parsed_rec = lib.parse_valid_owner_record(s3_rec)
                            if _parsed_rec is not None:
                                _r_owner, _r_epoch = _parsed_rec
                                try:
                                    _local_ep = int(st["epoch"])
                                except (TypeError, ValueError):
                                    _local_ep = None
                                if _r_owner != (st.get("host_id") or ds_cfg["host_id"]) or (_local_ep is not None and _r_epoch != _local_ep):
                                    s3_fenced = True
                            # Bind to the mounted instance backend when recorded: a different CLI backend is not authoritative.
                            if st.get("s3_endpoint") and ds_cfg.get("s3_endpoint") and st["s3_endpoint"].rstrip("/") != ds_cfg["s3_endpoint"].rstrip("/"):
                                s3_fenced = False
                            if st.get("s3_bucket") and ds_cfg.get("bucket") and st["s3_bucket"] != ds_cfg["bucket"]:
                                s3_fenced = False
                            if "s3_prefix" in st and st.get("s3_prefix", "") != ds_cfg.get("prefix", ""):
                                s3_fenced = False

                        committed = (s3_fenced
                                     and _committed_local_promotion(spath, ds_cfg, st, s3_rec))
                        interrupted = s3_fenced and lib.promotion_predecessor(spath, st, s3_rec)
                        if interrupted:
                            s3_fenced = False
                            if srv_alive:
                                actions.append({"dataset": dsid, "action": "promotion_interrupted",
                                                "reason": "predecessor_preserved", "healthy": False})
                                if _precheck_block is None:
                                    pitr_health_results.append({
                                        "dataset": dsid, "ok": False, "healthy": False, "alert": True,
                                        "reason": "promotion_interrupted", "exit_code": 6,
                                        "message": f"Retry promote for {dsid} to finish local handover",
                                    })
                        # Own successful rollback that was not recorded locally (read failed, or promoter died).
                        # Same owner, and S3 epoch is the pre-promote / rollback-target epoch: not a takeover.
                        if s3_fenced and s3_checked and srv_alive:
                            if _restore_own_rollback(spath, st, s3_rec, ds_cfg, merge=True):
                                _reconcile_base = copy.deepcopy(st)
                                s3_fenced = False

                        if mounted and srv_alive and not log_fenced and not s3_fenced:
                            if not wd_alive:
                                wd_log = st.get("wd_log") or os.path.join(os.path.dirname(spath), "watchdog.log")
                                wp_pid, wp_st = _spawn_watchdog(ds_cfg["bot_ws_bin"], spath, wd_log)
                                st["watchdog_pid"] = wp_pid
                                st["watchdog_starttime"] = wp_st
                                lib.merge_state_json(spath, _reconcile_base, st)
                                actions.append({"dataset": dsid, "action": "watchdog_restarted", "watchdog_pid": wp_pid, "mount_id": st.get("mount_id")})
                            elif not interrupted:
                                actions.append({"dataset": dsid, "action": "healthy", "mount_id": st.get("mount_id")})
                            continue

                        # Live server, not confirmed fenced, FUSE missing: may be the window between lease detach
                        # and publishing lease_expired, or a crashed FUSE client. Never kill the server here.
                        if srv_alive and not log_fenced and not s3_fenced and not mounted:
                            if not wd_alive:
                                wd_log = st.get("wd_log") or os.path.join(os.path.dirname(spath), "watchdog.log")
                                wp_pid, wp_st = _spawn_watchdog(ds_cfg["bot_ws_bin"], spath, wd_log)
                                st["watchdog_pid"] = wp_pid
                                st["watchdog_starttime"] = wp_st
                                lib.merge_state_json(spath, _reconcile_base, st)
                                actions.append({"dataset": dsid, "action": "live_server_detached_watchdog_restarted", "watchdog_pid": wp_pid})
                            else:
                                actions.append({"dataset": dsid, "action": "live_server_detached_preserved"})
                            continue

                        # F-02: Preserve live ZeroFS server during lease_expired / remount_required outage (FUSE intentionally detached)
                        if (
                            st.get("status") in ("lease_expired", "remount_required")
                            and srv_alive
                            and not log_fenced
                            and not s3_fenced
                        ):
                            if not wd_alive:
                                wd_log = st.get("wd_log") or os.path.join(os.path.dirname(spath), "watchdog.log")
                                wp_pid, wp_st = _spawn_watchdog(ds_cfg["bot_ws_bin"], spath, wd_log)
                                st["watchdog_pid"] = wp_pid
                                st["watchdog_starttime"] = wp_st
                                lib.merge_state_json(spath, _reconcile_base, st)
                                actions.append({"dataset": dsid, "action": "lease_expired_watchdog_restarted", "watchdog_pid": wp_pid})
                            else:
                                actions.append({"dataset": dsid, "action": "lease_expired_preserved"})
                            continue

                        # A failed check against different storage must not rewrite local state
                        # or tear down the recorded mount. Watchdog restart above is local supervision.
                        if _storage_mismatch:
                            continue

                        lib.stop_local_instance(st, deposed=s3_fenced or log_fenced, lazy=True)

                        if committed or interrupted:
                            # Old processes and mount are retired. Persist restart intent even
                            # on a supervision-only pass or when health blocks startup.
                            _retire_instance(st)
                            st.update(epoch=s3_rec["epoch"], generation=s3_rec["generation"],
                                      desired_mounted=True, status="promoting", promoting_id=s3_rec["promote_id"])
                            st = lib.merge_state_json(spath, _reconcile_base, st)
                            _reconcile_base = copy.deepcopy(st)
                            s3_fenced = False

                        if s3_fenced:
                            st["status"] = "fenced"
                            st["desired_mounted"] = False
                            lib.merge_state_json(spath, _reconcile_base, st)
                            if args.autostart:
                                refused_steal = True
                                actions.append({
                                    "dataset": dsid,
                                    "action": "refused_autostart",
                                    "reason": "owned_by_other_host" if s3_rec else "unowned_requires_promote",
                                    "r2_owner": s3_rec.get("owner") if s3_rec else None,
                                    "r2_epoch": s3_rec.get("epoch") if s3_rec else None,
                                })
                            else:
                                actions.append({
                                    "dataset": dsid,
                                    "action": "fenced_cleaned",
                                    "r2_owner": s3_rec.get("owner") if s3_rec else None,
                                    "r2_epoch": s3_rec.get("epoch") if s3_rec else None,
                                })
                            continue

                        # Stop before autostart ownership decisions when the precheck failed.
                        # A missing or unreadable owner must not clear desired_mounted, and an
                        # uncaught owner read must not abort the rest of the fleet.
                        if _precheck_block is not None or migration_blocks_mount:
                            continue

                        if not args.autostart or not st.get("desired_mounted", False):
                            if st.get("status") != "promoting" or not st.get("desired_mounted"):
                                st["status"] = "cleaned"
                            lib.merge_state_json(spath, _reconcile_base, st)
                            actions.append({"dataset": dsid, "action": "cleaned"})
                            continue

                        # Autostart requested: MUST verify S3 owner == host_id and epoch matches!
                        store = _make_epoch_store(ds_cfg, dsid)
                        rec = s3_rec if s3_checked else store.get_owner(dsid)[0]
                        if not lib.parse_valid_owner_record(rec) or (s3_checked and not fresh_owner):
                            raise GrailError(f"Cannot confirm owner of {dsid}, retry autostart",
                                             reason="owner_unconfirmed")
                        if rec.get("owner") != ds_cfg["host_id"]:
                            st["status"] = "fenced"
                            st["desired_mounted"] = False
                            lib.merge_state_json(spath, _reconcile_base, st)
                            refused_steal = True
                            actions.append({
                                "dataset": dsid,
                                "action": "refused_autostart",
                                "reason": "owned_by_other_host" if rec else "unowned_requires_promote",
                                "r2_owner": rec.get("owner") if rec else None,
                                "r2_epoch": rec.get("epoch") if rec else None,
                            })
                            continue

                        if (st.get("epoch") is not None and int(rec["epoch"]) != int(st["epoch"])) or (
                                st.get("status") == "promoting" and st.get("promoting_id")
                                and rec.get("promote_id") != st["promoting_id"]):
                            st["status"] = "fenced"
                            st["desired_mounted"] = False
                            lib.merge_state_json(spath, _reconcile_base, st)
                            refused_steal = True
                            actions.append({
                                "dataset": dsid,
                                "action": "refused_autostart",
                                "reason": "epoch_advanced_elsewhere",
                                "local_epoch": st.get("epoch"),
                                "r2_epoch": rec.get("epoch"),
                            })
                            continue

                        if observed_owner and lib.parse_valid_owner_record(observed_owner) != lib.parse_valid_owner_record(rec):
                            raise GrailError(f"Owner changed during reconcile of {dsid}, retry autostart",
                                             reason="owner_unconfirmed")
                        if not history_locked:
                            raise GrailError(f"History busy for {dsid}, retry autostart", reason="history_busy")
                        ds_cfg = _reconcile_profile_cfg(ds_cfg, ds_raw, st, args)
                        if not ds_cfg["password"]:
                            raise GrailError(f"Missing ZEROFS_PASSWORD for autostart of '{dsid}'", exit_code=3, reason="missing_credentials")

                        _check_admission_and_budget(ds_cfg, dsid)
                        gm = _resolve_guard_mode(st.get("guard_mode") or ds_cfg["guard_mode"])
                        res = _mount_internal(
                            ds_cfg,
                            dsid,
                            guard_mode=gm,
                            epoch=int(rec["epoch"]),
                            generation=int(rec["generation"]),
                            store=store,
                            handover=True,
                        )
                        actions.append({"dataset": dsid, "action": "restarted", "mount_id": res["mount_id"], "pid": res["pid"]})
                    except Exception as exc:
                        lock_busy = isinstance(exc, lib.LockTimeout)
                        loop_error = True
                        actions.append({
                            "dataset": dsid, "action": "error", "healthy": False, "alert": True,
                            "reason": getattr(exc, "reason", None) or "reconcile_dataset_failed",
                            "message": lib.redact_secrets(str(exc), ds_cfg),
                            "exit_code": getattr(exc, "exit_code", 6),
                        })
                        print(f"[grailctl] ALERT reconcile dataset={dsid}: {lib.redact_secrets(str(exc), ds_cfg)}", file=sys.stderr)
                    finally:
                        if _precheck_block is not None:
                            for action in actions[_pitr_action_start:]:
                                if action.get("dataset") == dsid and action.get("action") == "healthy":
                                    action["action"] = "unhealthy"
                                    action["healthy"] = False
                                    action.setdefault("reason", _precheck_block["reason"])
                                    action.setdefault("message", _precheck_block["message"])
                        elif not lock_busy and _is_pitr_enabled(ds_raw):
                            _mig_now = lib.read_json_safe(os.path.join(os.path.dirname(spath), "pitr-migration.json"))
                            if isinstance(_mig_now, dict) and not _mig_now.get("verified"):
                                pitr_health_results.append({
                                    "dataset": dsid, "ok": False, "healthy": False, "alert": True,
                                    "reason": "storage_reset_unverified",
                                    "message": "storage reset requires a successful pitr-check before autostart",
                                    "exit_code": 6,
                                })
                                for action in actions[_pitr_action_start:]:
                                    if action.get("dataset") == dsid and action.get("action") == "healthy":
                                        action["action"] = "unhealthy"
                                        action["healthy"] = False
                                        action["reason"] = "storage_reset_unverified"
                            else:
                                pitr_health_results.append(_apply_reconcile_pitr_health(ds_cfg, dsid, actions, _pitr_action_start))
            except Exception as exc:
                loop_error = True
                actions.append({
                    "dataset": dsid, "action": "error", "healthy": False, "alert": True,
                    "reason": getattr(exc, "reason", None) or "reconcile_dataset_failed",
                    "message": str(exc), "exit_code": getattr(exc, "exit_code", 6),
                })
                print(f"[grailctl] ALERT reconcile dataset={dsid}: {exc}", file=sys.stderr)
        return actions, pitr_health_results, refused_steal, loop_error

    def _collect(result):
        nonlocal refused_steal, loop_error
        a, h, refused, error = result
        actions.extend(a)
        pitr_health_results.extend(h)
        refused_steal = refused_steal or refused
        loop_error = loop_error or error

    parallel = getattr(args, "parallel", None)
    if parallel is not None and (isinstance(parallel, bool) or not isinstance(parallel, int) or not 1 <= parallel <= 8):
        raise GrailError("--parallel must be between 1 and 8", exit_code=2, reason="invalid_args")
    if parallel is not None and parallel > 1 and not args.autostart:
        raise GrailError("--parallel requires --autostart", exit_code=2, reason="invalid_args")
    workers = _reconcile_workers(args, sdir, target_ids)
    completed = {}
    candidates = workers[1]
    for dsid in target_ids:
        if dsid in candidates:
            if not completed:
                completed.update(_run_parallel_reconcile(candidates, _reconcile_dataset, workers[0]))
            _collect(completed[dsid])
        else:
            _collect(_reconcile_dataset(dsid))

    if not args.dataset:
        # A failed first promotion may never have created local state. Check configured
        # PITR datasets as well, without mounting or taking ownership of them.
        raw = _load_raw_config(getattr(args, "config", None))
        configured = raw.get("datasets") or []
        configured_ids = list(configured) if isinstance(configured, dict) else [
            d["id"] for d in configured if isinstance(d, dict) and d.get("id")
        ]
        for extra_id in configured_ids:
            extra_id = str(extra_id)
            if extra_id in target_ids:
                continue
            try:
                c, d = _resolve_config(args, dataset_override=extra_id)
                if _is_pitr_enabled(d):
                    h = _check_pitr_epochs(c, extra_id)
                    pitr_health_results.append(h)
                    if h["alert"]:
                        actions.append({
                            "dataset": extra_id, "action": "unhealthy", "healthy": False,
                            "reason": h["reason"], "message": h["message"], "pitr_health": dict(h),
                        })
            except Exception as exc:
                loop_error = True
                actions.append({
                    "dataset": extra_id, "action": "error", "healthy": False, "alert": True,
                    "reason": getattr(exc, "reason", None) or "reconcile_dataset_failed",
                    "message": str(exc), "exit_code": getattr(exc, "exit_code", 6),
                })

    rc = _pitr_health_rc(pitr_health_results)
    payload = {"host_id": cfg["host_id"], "actions": actions}
    if rc in (0, PITR_NOT_INITIALIZED_RC) and (loop_error or refused_steal):
        rc = 6 if loop_error else 4
        if pitr_health_results or loop_error:
            if loop_error:
                failure = next(a for a in actions if a["action"] == "error")
            else:
                failure = next(a for a in actions if a["action"] == "refused_autostart" and "r2_epoch" in a)
            payload["reason"] = failure["reason"]
            payload["message"] = failure.get("message") or f'{failure["dataset"]}: {failure["reason"]}'
    elif rc:
        payload["reason"] = _pitr_summary_reason(pitr_health_results)
        payload["message"] = "; ".join(h["message"] for h in pitr_health_results if h["alert"])
    if pitr_health_results:
        payload.update(pitr_health=pitr_health_results, healthy=rc == 0,
                       alert=rc not in (0, PITR_NOT_INITIALIZED_RC))
    if loop_error:
        payload.update(alert=True, healthy=False)
    payload.update(ok=rc == 0, exit_code=rc)
    _emit(payload, cfg)
    return rc


def cmd_usage(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Report monthly R2 Class A/B usage; with --aggregate, publish host snapshot and sum across hosts in S3."""
    if args.dataset is None:
        raw_ds = cfg.get("raw_datasets") or []
        items = list(raw_ds.values()) if isinstance(raw_ds, dict) else raw_ds if isinstance(raw_ds, list) else []
        ds_items = [it for it in items if isinstance(it, dict)]
        if ds_items and all(it.get("backend") == "zfs" for it in ds_items):
            return _zfs_usage(args, cfg)
    bud = cfg["budget"]
    local_u = r2_usage.get_month_usage(
        cfg["registry_dir"],
        dataset=args.dataset,
        warn_threshold=int(bud["class_a_warn"]),
        hard_limit=int(bud["class_a_hard_limit"]),
        per_volume_hard_limit=bud.get("per_volume_class_a_hard_limit"),
    )
    payload: Dict[str, Any] = {"ok": True, "host_id": cfg["host_id"], "local": local_u}
    if args.aggregate:
        store = _make_epoch_store(cfg, args.dataset or "_usage")
        full_local = r2_usage.get_month_usage(cfg["registry_dir"])
        month = full_local["month"]
        if args.dataset:
            with lib.history_lock(cfg["registry_dir"], args.dataset):
                _enforce_storage_binding(cfg, args.dataset)
                store.publish_host_usage(month, cfg["host_id"], full_local)
        else:
            # Fleet usage is not stored under a dataset.
            store.publish_host_usage(month, cfg["host_id"], full_local)
        payload["fleet"] = store.aggregate_month_usage(month)
    tot_u = (payload.get("fleet") or {}).get("fleet_total") or local_u.get("total") or {}
    import rpo_policy
    payload["cadence"] = {
        "priority": rpo_policy.compute_effective_cadence(
            int(tot_u.get("class_a") or 0),
            int(tot_u.get("class_b") or 0),
            cfg["rpo"],
            is_priority=True,
        ),
        "normal": rpo_policy.compute_effective_cadence(
            int(tot_u.get("class_a") or 0),
            int(tot_u.get("class_b") or 0),
            cfg["rpo"],
            is_priority=False,
        ),
    }
    _emit(payload, cfg)
    return 0


def cmd_cadence(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Compute effective RPO sync interval and budget-guard admission decision (0 S3 ops)."""
    import rpo_policy
    overrides: Dict[str, Any] = {}
    if getattr(args, "priority_interval_secs", None) is not None:
        overrides["priority_interval_secs"] = args.priority_interval_secs
    if getattr(args, "default_interval_secs", None) is not None:
        overrides["default_interval_secs"] = args.default_interval_secs
    if getattr(args, "headroom_factor", None) is not None:
        overrides["headroom_factor"] = args.headroom_factor
    if getattr(args, "active_priority_volumes", None) is not None:
        overrides["active_priority_volumes"] = args.active_priority_volumes

    policy = dict(cfg["rpo"])
    if overrides:
        policy = rpo_policy.resolve_rpo_config({"rpo": policy, "budget": cfg["budget"]}, None, overrides=overrides)

    local_u = r2_usage.get_month_usage(
        cfg["registry_dir"],
        dataset=args.dataset,
        warn_threshold=int(cfg["budget"]["class_a_warn"]),
        hard_limit=int(cfg["budget"]["class_a_hard_limit"]),
    )
    used_a = int(args.fleet_class_a) if getattr(args, "fleet_class_a", None) is not None else int(local_u["total"]["class_a"])
    used_b = int(args.fleet_class_b) if getattr(args, "fleet_class_b", None) is not None else int(local_u["total"]["class_b"])

    is_prio = bool(getattr(args, "priority", False)) or bool(ds.get("priority", False))
    decision = rpo_policy.compute_effective_cadence(
        used_a,
        used_b,
        policy,
        is_priority=is_prio,
        active_priority_volumes=getattr(args, "active_priority_volumes", None),
    )
    _emit({"ok": True, "dataset": args.dataset, "policy": policy, "cadence": decision}, cfg)
    return 0 if decision["admitted"] else 7


def _confirm_sqlite_writer(args, cfg, store, dataset_id: str, epoch: Optional[int], epoch_source: str) -> int:
    """Fail-closed ownership confirmation for SQLite lane writes (R-01/R-02).

    Returns the confirmed epoch. Raises GrailError rc=4 unless owner.json names this host
    and its epoch equals the resolved local epoch. With no owner record, only an explicit
    --init may create epoch 1 for this host.
    """
    host = cfg["host_id"]
    try:
        cur, _ = store.get_owner(dataset_id)
        if cur is None:
            if not getattr(args, "init", False):
                raise GrailError(
                    f"SQLite lane refused: no S3 owner record for dataset '{dataset_id}'; "
                    "pass --init to create the first owner record for this host",
                    exit_code=4, reason="no_owner_record",
                )
            if epoch is not None and epoch != 1:
                raise GrailError(
                    f"SQLite lane --init creates epoch 1, but {epoch_source} says epoch {epoch}",
                    exit_code=4, reason="fenced",
                )
            promote_err = None
            try:
                store.promote_epoch(dataset_id, host, expect_epoch=0)
            except s3_epoch.S3EpochError as e:
                promote_err = e  # Lost the race or ambiguous result: re-read and verify below.
            cur, _ = store.get_owner(dataset_id)
            if cur is None:
                if promote_err is not None:
                    raise GrailError(
                        f"SQLite lane --init could not create the owner record: {promote_err}",
                        exit_code=getattr(promote_err, "exit_code", 5), reason="s3_error",
                    ) from promote_err
                raise GrailError("SQLite lane --init could not create the owner record", exit_code=5, reason="s3_error")
            if epoch is None:
                epoch = 1
    except s3_epoch.S3EpochError as e:
        raise GrailError(str(e), exit_code=getattr(e, "exit_code", 5), reason="s3_error") from e

    owner_epoch = cur.get("epoch") if isinstance(cur, dict) else None
    if isinstance(owner_epoch, bool) or not isinstance(owner_epoch, int) or owner_epoch <= 0:
        raise GrailError("SQLite lane refused: malformed S3 owner record", exit_code=4, reason="invalid_owner_record")
    if cur.get("owner") != host:
        raise GrailError(
            f"SQLite lane fenced: S3 owner={cur.get('owner')} epoch={owner_epoch}, local host={host}",
            exit_code=4, reason="fenced",
        )
    if epoch is None:
        # No local epoch: adopt the owner epoch only because this host is the confirmed owner.
        return owner_epoch
    if epoch != owner_epoch:
        raise GrailError(
            f"SQLite lane fenced: S3 owner={cur.get('owner')} epoch={owner_epoch}, "
            f"local host={host} epoch={epoch} ({epoch_source})",
            exit_code=4, reason="fenced",
        )
    return epoch


def cmd_sqlite_lane(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Optional near-real-time SQLite WAL-shipping lane (disabled by default; requires --enable-sqlite-lane)."""
    if not cfg.get("sqlite_lane", {}).get("enabled", False):
        raise GrailError(
            "SQLite lane is disabled by default. Pass --enable-sqlite-lane or set sqlite_lane.enabled=true in config.",
            exit_code=2,
            reason="sqlite_lane_disabled",
        )
    dataset_id = args.dataset
    action = args.action
    store = _make_epoch_store(cfg, dataset_id)
    encrypt = not bool(getattr(args, "no_encrypt", False))
    pw = cfg.get("password") if encrypt else None
    if encrypt and not pw and action != "status":
        raise GrailError(
            "SQLite lane requires a password for encryption; pass --no-encrypt to use plaintext explicitly",
            exit_code=3,
            reason="decryption_failed" if action == "restore" else "encryption_required",
        )

    if encrypt and action != "status":
        _ensure_site()
    import sqlite_lane

    try:
        db_id = sqlite_lane._safe_db_id(args.db or "", args.db_id)
    except sqlite_lane.SqliteLaneError as e:
        raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e

    if action == "restore":
        if not args.out:
            raise GrailError("sqlite-lane restore requires --db-id (or --db) and --out", exit_code=2, reason="invalid_args")
        try:
            res = sqlite_lane.restore_sqlite_lane(
                store,
                dataset_id,
                db_id,
                args.out,
                epoch=args.epoch,
                password=pw,
            )
        except sqlite_lane.SqliteLaneError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e
        _emit(res, cfg)
        return 0

    if action == "gc":
        lane_file = os.path.join(cfg["registry_dir"], "sqlite_lane", dataset_id, f"{db_id}.json")
        lane = lib.read_json_safe(lane_file) or {}
        local = lib.read_json_safe(_state_path(cfg, dataset_id)) or {}
        if getattr(args, "init", False):
            raise GrailError("sqlite-lane gc does not accept --init", exit_code=2, reason="invalid_args")
        local = local if isinstance(local, dict) else {}
        lane = lane if isinstance(lane, dict) else {}
        # Never infer a destructive GC epoch from the remote owner: a deposed host must stay deposed.
        gc_epoch = args.epoch if args.epoch is not None else (local.get("epoch") or lane.get("epoch"))
        if gc_epoch is None:
            # No local epoch: only a confirmed current owner may run GC, using its own owner epoch (R-01).
            try:
                cur, _ = store.get_owner(dataset_id)
            except s3_epoch.S3EpochError as e:
                raise GrailError(str(e), exit_code=getattr(e, "exit_code", 5), reason="s3_error") from e
            if cur is None:
                raise GrailError(
                    f"SQLite lane GC refused: no S3 owner record for dataset '{dataset_id}'",
                    exit_code=4, reason="no_owner_record",
                )
            if not isinstance(cur, dict) or cur.get("owner") != cfg["host_id"]:
                raise GrailError(
                    f"SQLite lane GC fenced: S3 owner={cur.get('owner') if isinstance(cur, dict) else None}, local host={cfg['host_id']}",
                    exit_code=4, reason="fenced",
                )
            gc_epoch = cur.get("epoch")
        try:
            if isinstance(gc_epoch, bool):
                raise ValueError()
            gc_epoch = int(gc_epoch)
        except (TypeError, ValueError):
            raise GrailError(f"Invalid GC epoch {gc_epoch!r}", exit_code=4, reason="invalid_owner_record")
        local_gen = int(lane.get("generation") or 0) if int(lane.get("epoch") or -1) == int(gc_epoch) else None
        import sqlite_lane_gc
        try:
            with lib.history_lock(cfg["registry_dir"], dataset_id):
                _enforce_storage_binding(cfg, dataset_id)
                res = sqlite_lane_gc.gc_sqlite_lane(
                    store, dataset_id, db_id, cfg["host_id"], int(gc_epoch),
                    keep_previous=int(cfg["sqlite_lane"]["keep_previous"]),
                    dry_run=bool(getattr(args, "dry_run", False)), password=pw,
                    local_generation=local_gen,
                )
        except sqlite_lane.SqliteLaneError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e
        except s3_epoch.S3EpochError as e:
            raise GrailError(str(e), exit_code=getattr(e, "exit_code", 5), reason="s3_error") from e
        _emit(res, cfg)
        return 0

    if not args.db:
        raise GrailError(f"sqlite-lane {action} requires --db <path>", exit_code=2, reason="invalid_args")

    # Resolve epoch fail-closed (R-01/R-02): explicit --epoch > local state.json > lane state.
    # The remote owner record is never adopted blindly and epoch 1 is never invented.
    lane_state = os.path.join(cfg["registry_dir"], "sqlite_lane", dataset_id, f"{db_id}.json")
    epoch = args.epoch
    epoch_source = "--epoch"
    if epoch is None:
        st = lib.read_json_safe(_state_path(cfg, dataset_id)) or {}
        st = st if isinstance(st, dict) else {}
        if st.get("epoch") is not None:
            epoch, epoch_source = st.get("epoch"), "local state.json"
        else:
            lane_prev = lib.read_json_safe(lane_state) or {}
            lane_prev = lane_prev if isinstance(lane_prev, dict) else {}
            if lane_prev.get("epoch") is not None and lane_prev.get("dataset", dataset_id) == dataset_id:
                epoch, epoch_source = lane_prev.get("epoch"), "sqlite lane state"
    if epoch is not None:
        try:
            if isinstance(epoch, bool):
                raise ValueError()
            epoch = int(epoch)
            if epoch <= 0:
                raise ValueError()
        except (TypeError, ValueError):
            raise GrailError(f"Invalid writer epoch {epoch!r} from {epoch_source}", exit_code=2, reason="invalid_args")

    watch_base_int = None
    watch_verify_secs = 60.0
    if action == "watch":
        # Validate watch arguments before --init can create an ownership record.
        watch_base_int = float(args.interval_secs if args.interval_secs is not None else cfg["sqlite_lane"]["interval_secs"])
        if not (watch_base_int > 0) or watch_base_int != watch_base_int or watch_base_int == float("inf"):
            raise GrailError("--interval-secs must be a positive number", exit_code=2, reason="invalid_args")
        if args.verify_owner_secs is not None:
            watch_verify_secs = float(args.verify_owner_secs)
        if args.verify_owner_every is not None:
            if int(args.verify_owner_every) <= 0:
                raise GrailError("--verify-owner-every must be >= 1 (owner checks cannot be disabled)", exit_code=2, reason="invalid_args")
            if args.verify_owner_secs is None:
                watch_verify_secs = float(args.verify_owner_every) * watch_base_int
        if not (watch_verify_secs > 0) or watch_verify_secs != watch_verify_secs or watch_verify_secs == float("inf"):
            raise GrailError("--verify-owner-secs must be a positive number", exit_code=2, reason="invalid_args")

    if action in ("sync-once", "watch"):
        with lib.history_lock(cfg["registry_dir"], dataset_id):
            _enforce_storage_binding(cfg, dataset_id)
            epoch = _confirm_sqlite_writer(args, cfg, store, dataset_id, epoch, epoch_source)

    if epoch is None and action != "status":
        raise GrailError(f"sqlite-lane {action}: no writer epoch", exit_code=2, reason="invalid_args")
    shipper = sqlite_lane.SqliteLaneShipper(
        store,
        dataset_id,
        cfg["host_id"],
        args.db,
        epoch if epoch is not None else 0,
        db_id=db_id,
        password=pw,
        encrypt=encrypt,
        state_file=lane_state,
        checkpoint_frame_threshold=int(cfg["sqlite_lane"]["checkpoint_frames"]),
    )

    if action == "status":
        _emit({
            "ok": True,
            "dataset": dataset_id,
            "db_id": db_id,
            "epoch": epoch,
            "enabled": True,
            "state": shipper.state,
            "state_file": lane_state,
        }, cfg)
        return 0

    def maybe_auto_gc(sync_res: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not cfg["sqlite_lane"].get("auto_gc", True):
            return None
        if sync_res.get("action") not in ("base_snapshot", "base_and_wal"):
            return None
        import sqlite_lane_gc
        try:
            return sqlite_lane_gc.gc_sqlite_lane(
                store, dataset_id, db_id, cfg["host_id"], int(epoch),
                keep_previous=int(cfg["sqlite_lane"]["keep_previous"]), password=pw,
                local_generation=int(shipper.state.get("generation") or 0),
            )
        except sqlite_lane.SqliteLaneError as e:
            if e.exit_code == 4 and e.reason in ("fenced", "newer_epoch_objects"):
                raise
            # The new snapshot is already durable; GC can be retried later.
            return {"ok": False, "action": "gc", "skipped": True, "reason": e.reason, "error": str(e)}
        except s3_epoch.S3EpochError as e:
            return {"ok": False, "action": "gc", "skipped": True, "reason": "s3_error", "error": str(e)}

    if action == "sync-once":
        try:
            with lib.history_lock(cfg["registry_dir"], dataset_id):
                _enforce_storage_binding(cfg, dataset_id)
                shipper.verify_epoch_owner()
                res = shipper.sync_once(verify_owner=True)
                gc_res = maybe_auto_gc(res)
            if gc_res is not None:
                res["gc"] = gc_res
        except sqlite_lane.SqliteLaneError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e
        except s3_epoch.S3EpochError as e:
            raise GrailError(str(e), exit_code=getattr(e, "exit_code", 5), reason="s3_error") from e
        _emit(res, cfg)
        return 0

    if action == "watch":
        base_int = watch_base_int
        verify_secs = watch_verify_secs
        max_cycles = args.max_cycles
        cycles_done = 0
        total_puts = 0
        total_frames = 0
        gc_deleted = 0
        last_gc_error = None
        transient_errors = 0
        last_transient = None
        import rpo_policy
        last_check = time.monotonic()  # ownership confirmed by _confirm_sqlite_writer
        next_sync = last_check
        try:
            while max_cycles is None or cycles_done < max_cycles:
                local_u = r2_usage.get_month_usage(cfg["registry_dir"])
                cad = rpo_policy.compute_effective_cadence(
                    int(local_u["total"]["class_a"]),
                    int(local_u["total"]["class_b"]),
                    cfg["rpo"],
                    is_priority=True,
                )
                if not cad["admitted"]:
                    raise GrailError("SQLite lane paused: R2 hard limit reached", exit_code=7, reason="r2_hard_limit", extra={"cadence": cad})
                # Scale watch interval proportionally if budget guard lengthened priority interval
                scale = max(1.0, float(cad["effective_interval_secs"]) / float(max(1, cad["configured_interval_secs"])))
                eff_sleep = base_int * scale
                now = time.monotonic()
                sync_due = now >= next_sync
                try:
                    if sync_due:
                        # Every sync cycle re-confirms ownership right before it may write.
                        with lib.history_lock(cfg["registry_dir"], dataset_id):
                            _enforce_storage_binding(cfg, dataset_id)
                            shipper.verify_epoch_owner()
                            last_check = time.monotonic()
                            r = shipper.sync_once(verify_owner=False)
                            gc_res = maybe_auto_gc(r)
                        if gc_res is not None:
                            gc_deleted += int(gc_res.get("deleted_objects") or 0)
                            if not gc_res.get("ok"):
                                last_gc_error = gc_res
                        total_puts += int(r["puts"])
                        total_frames += int(r["frames_shipped"])
                        cycles_done += 1
                        next_sync = time.monotonic() + eff_sleep
                    elif now - last_check >= verify_secs:
                        # Time-based owner check between sync cycles (budget slowdown may stretch them).
                        shipper.verify_epoch_owner()
                        last_check = time.monotonic()
                except sqlite_lane.SqliteLaneError as e:
                    if e.exit_code == 4:
                        raise
                    if e.exit_code == 5 and e.reason in ("snapshot_inconsistent", "wal_unstable", "generation_conflict", "s3_transient"):
                        transient_errors += 1
                        last_transient = str(e)
                        last_check = time.monotonic()
                        if sync_due:
                            cycles_done += 1
                            next_sync = time.monotonic() + eff_sleep
                    else:
                        raise
                except s3_epoch.S3EpochError as e:
                    if getattr(e, "exit_code", 5) != 5:
                        raise
                    # Transient S3 failure: nothing was written; keep watching (R-06).
                    transient_errors += 1
                    last_transient = str(e)
                    last_check = time.monotonic()
                    if sync_due:
                        cycles_done += 1
                        next_sync = time.monotonic() + eff_sleep
                if max_cycles is None or cycles_done < max_cycles:
                    now = time.monotonic()
                    wake = min(next_sync, last_check + verify_secs)
                    time.sleep(max(0.05, wake - now))
        except sqlite_lane.SqliteLaneError as e:
            raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e
        except s3_epoch.S3EpochError as e:
            raise GrailError(str(e), exit_code=getattr(e, "exit_code", 5), reason="s3_error") from e
        except KeyboardInterrupt:
            pass
        _emit({
            "ok": True,
            "action": "watch",
            "dataset": dataset_id,
            "db_id": db_id,
            "epoch": epoch,
            "cycles": cycles_done,
            "total_puts": total_puts,
            "total_frames_shipped": total_frames,
            "gc_deleted_objects": gc_deleted,
            "gc_last_error": last_gc_error,
            "transient_errors": transient_errors,
            "last_transient_error": last_transient,
            "verify_owner_secs": verify_secs,
        }, cfg)
        return 0

    raise GrailError(f"Unknown sqlite-lane action: {action}", exit_code=2, reason="invalid_args")

def _ring_store(cfg, dataset_id, *, allow_ring_repair=False):
    """Ring metadata can be verified and fenced without decrypting any pack."""
    # pitr_lib imports cryptography lazily, only for pack encryption/decryption.
    import pitr_lib

    if not (cfg["s3_endpoint"] and cfg["bucket"] and cfg["access_key"] and cfg["secret_key"]):
        raise GrailError("Missing S3/R2 credentials for PITR ring fence", exit_code=3, reason="missing_credentials")
    client = _dataset_client(cfg, dataset_id, allow_ring_repair=allow_ring_repair)
    return pitr_lib.PitrStore(
        s3=pitr_lib.MeteredS3(client),
        base_prefix=cfg["prefix"],
        dataset=dataset_id,
        master_key="fence-only",
        host_id=cfg["host_id"],
        epoch_store=s3_epoch.EpochStore(client, base_prefix=cfg["prefix"]),
    )


def _refuse_unmounted_snapshot_source(cfg: Dict[str, Any], dataset_id: str, source: Optional[str]) -> None:
    """If the snapshot source is this dataset's mountpoint and it is not mounted, the directory is the empty underlying mountpoint."""
    if not source:
        return
    st = lib.read_json_safe(_state_path(cfg, dataset_id)) or {}
    mnt = st.get("mnt")
    if not mnt:
        return
    if os.path.realpath(source) != os.path.realpath(mnt):
        return
    if not lib.is_fuse_mounted(mnt):
        raise GrailError(
            f"PITR snapshot source {source} is the mountpoint of {dataset_id}, but it is not mounted; refusing to snapshot the empty underlying directory",
            exit_code=2,
            reason="pitr_source_not_mounted",
        )

def _make_pitr_store(cfg: Dict[str, Any], dataset_id: str, check_epoch: bool = True, *, allow_ring_repair=False):
    if not _pitr_available():
        raise GrailError(
            f"PITR library unavailable (install cryptography>=51.0.1): {_PITR_IMPORT_ERR}",
            exit_code=3,
            reason="pitr_unavailable",
        )
    if not (cfg["s3_endpoint"] and cfg["bucket"] and cfg["access_key"] and cfg["secret_key"]):
        raise GrailError("Missing S3/R2 endpoint, bucket, or credentials for PITR", exit_code=3, reason="missing_credentials")
    if not cfg.get("master_key"):
        raise GrailError(
            "Missing GRAIL_MASTER_KEY / GRAIL_BUNDLE master key for PITR encryption",
            exit_code=3,
            reason="missing_master_key",
        )
    client = _dataset_client(cfg, dataset_id, allow_ring_repair=allow_ring_repair)
    metered = pitr_lib.MeteredS3(client)
    estore = s3_epoch.EpochStore(client, base_prefix=cfg["prefix"]) if check_epoch else None
    return pitr_lib.PitrStore(
        s3=metered,
        base_prefix=cfg["prefix"],
        dataset=dataset_id,
        master_key=cfg["master_key"],
        host_id=cfg["host_id"],
        epoch_store=estore,
    )


def cmd_history(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """PITR history commands: list, show, snapshot, restore, prune (CAS-fenced Uberblock Ring + .kpack)."""
    promote_restore = args.history_cmd == "restore" and getattr(args, "promote", False)
    if promote_restore and not (
        getattr(args, "experimental_promote", False)
        and os.environ.get("KEELSTATE_EXPERIMENTAL_PROMOTE") == "1"
    ):
        raise GrailError(
            "in-place promote disabled in v1; restore into a new path and swap manually after unmount",
            exit_code=2,
            reason="promote_disabled_v1",
        )
    if args.history_cmd in ("snapshot", "prune") or promote_restore:
        _enforce_storage_binding(cfg, args.dataset)
        with lib.history_lock(cfg["registry_dir"], args.dataset):
            _enforce_storage_binding(cfg, args.dataset)
            return _run_history(args, cfg)
    return _run_history(args, cfg)


def _run_history(args, cfg):
    dataset_id = args.dataset
    action = args.history_cmd
    check_epoch = not bool(getattr(args, "no_epoch_check", False))
    expected_epoch = getattr(args, "expected_epoch", None)
    if expected_epoch is None and check_epoch and action in ("snapshot", "restore", "prune"):
        st = lib.read_json_safe(_state_path(cfg, dataset_id)) or {}
        if st.get("epoch") is not None:
            expected_epoch = int(st["epoch"])
    if action == "snapshot" and check_epoch and expected_epoch is None and cfg.get("ks_backend_guard"):
        raise GrailError(f"history snapshot for '{dataset_id}' requires the writer's epoch "
                         "(no local epoch state and no --expected-epoch)", exit_code=4, reason="epoch_required")

    pstore = _make_pitr_store(cfg, dataset_id, check_epoch=check_epoch)
    try:
        if action == "list":
            res = pstore.list_history(tier=args.tier, since=args.since, limit=args.limit, verify=args.verify)
        elif action == "show":
            res = pstore.show_snapshot(
                args.at,
                include_files=args.files,
                diff_prev=args.diff_prev,
                verify_chunks=args.verify_chunks,
            )
        elif action == "snapshot":
            _enforce_ks_backend_binding(cfg, dataset_id, "history snapshot", tolerate_s3_errors=not check_epoch)
            _refuse_unmounted_snapshot_source(cfg, dataset_id, args.source)
            res = pstore.snapshot(
                args.source,
                tier=args.tier,
                full=args.full,
                force=args.force,
                expected_epoch=expected_epoch,
            )
        elif action == "restore":
            res = pstore.restore(
                args.at,
                to_dir=args.to_dir,
                promote=args.promote,
                target_dir=args.target_dir,
                verify_only=args.verify_only,
                dry_run=args.dry_run,
                expected_epoch=expected_epoch,
            )
        elif action == "prune":
            res = pstore.prune(
                keep_hot=args.keep_hot,
                keep_daily=args.keep_daily,
                keep_weekly=args.keep_weekly,
                grace_secs=args.grace,
                unsafe_grace=bool(getattr(args, "unsafe_grace", False)),
                pin_selector=args.at,
                dry_run=args.dry_run,
                expected_epoch=expected_epoch,
            )
        else:
            raise GrailError(f"Unknown history subcommand: {action}", exit_code=2, reason="invalid_args")
    except pitr_lib.EpochFencedError as e:
        raise GrailError(str(e), exit_code=4, reason="epoch_fenced") from e
    except pitr_lib.RingConflictError as e:
        raise GrailError(str(e), exit_code=4, reason="ring_cas_conflict") from e
    except pitr_lib.SelectorError as e:
        raise GrailError(str(e), exit_code=2, reason="invalid_selector") from e
    except pitr_lib.PromoteOutcomeUnknownError as e:
        raise GrailError(str(e), exit_code=5, reason="promote_outcome_unknown") from e
    except pitr_lib.PitrError as e:
        raise GrailError(str(e), exit_code=6, reason="pitr_error") from e
    except pitr_lib.PitrUnavailableError as e:
        raise GrailError(str(e), exit_code=3, reason="pitr_unavailable") from e

    _emit({"ok": True, "action": f"history.{action}", "dataset": dataset_id, **res}, cfg)
    return 0


def _pp_item_exists(pp_bin: str, vault: str, title: str) -> bool:
    env = os.environ.copy()
    env.setdefault("GROK_BOT_NAME", "Keelstate")
    r = subprocess.run([pp_bin, "find", "--vault", vault, title], env=env, capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        return False
    for line in r.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0] == vault and parts[2] == title:
            return True
    return False


def _pp_readback_sha256(pp_bin: str, vault: str, title: str, runtime_dir: str) -> Tuple[str, int]:
    """Read back password via the EXACT pp run --env-file code path grailctl uses; return (sha256_hex, length) only."""
    lib.ensure_runtime_dir(runtime_dir)
    fd, tmp_env = tempfile.mkstemp(prefix="grail-rb-", suffix=".env", dir=runtime_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(f"ZEROFS_PASSWORD=pass://{vault}/{title}/password\n")
        os.chmod(tmp_env, 0o600)
        env = os.environ.copy()
        env.setdefault("GROK_BOT_NAME", "Keelstate")
        py_code = (
            "import hashlib, json, os; "
            "pw = os.environ.get('ZEROFS_PASSWORD', ''); "
            "print(json.dumps({'sha256': hashlib.sha256(pw.encode()).hexdigest(), 'len': len(pw)}))"
        )
        r = subprocess.run(
            [pp_bin, "run", "--env-file", tmp_env, "--", sys.executable, "-c", py_code],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if r.returncode != 0:
            raise GrailError(f"pp run read-back failed (rc={r.returncode}): {r.stderr.strip()[:200]}", exit_code=3, reason="pp_readback_failed")
        info = json.loads(r.stdout.strip())
        return info["sha256"], int(info["len"])
    finally:
        if os.path.exists(tmp_env):
            try:
                os.unlink(tmp_env)
            except OSError:
                pass


def cmd_provision_password(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    """Idempotently provision a per-dataset ZeroFS encryption password in Proton Pass with read-back hash check.
    Never overwrites an existing item; never prints, logs, or passes the password in argv.
    """
    pp_bin = cfg.get("pp_bin")
    if not pp_bin or not os.path.exists(pp_bin):
        raise GrailError("Proton Pass wrapper (pp) not found", exit_code=3, reason="pp_unavailable")

    vault = args.vault or cfg.get("pp_vault") or ""
    item_name = args.item_name or f"grail-zerofs-{args.dataset}"

    if _pp_item_exists(pp_bin, vault, item_name):
        rb_hash, rb_len = _pp_readback_sha256(pp_bin, vault, item_name, cfg["runtime_dir"])
        if rb_len < 8:
            raise GrailError(f"Existing item '{item_name}' has password shorter than 8 chars", exit_code=3, reason="invalid_password")
        _emit({
            "ok": True,
            "dataset": args.dataset,
            "vault": vault,
            "item": item_name,
            "created": False,
            "existed": True,
            "verified": True,
            "password_len": rb_len,
            "sha256_prefix": rb_hash[:12],
            "password_ref": f"pass://{vault}/{item_name}/password",
        })
        return 0

    # Generate 256-bit URL-safe password (no '$' or quotes that could trip TOML / ZeroFS env expansion)
    pw = secrets.token_urlsafe(32)
    expected_hash = hashlib.sha256(pw.encode("utf-8")).hexdigest()
    pw_len = len(pw)

    lib.ensure_runtime_dir(cfg["runtime_dir"])
    fd, tpl_path = tempfile.mkstemp(prefix="grail-pp-tpl-", suffix=".json", dir=cfg["runtime_dir"])
    try:
        tpl = {
            "title": item_name,
            "username": f"grail-{args.dataset}",
            "email": None,
            "password": pw,
            "totp_uri": None,
            "urls": [],
            "extra_fields": [
                {"title": "purpose", "kind": "text", "value": f"Keelstate ZeroFS encryption password for dataset {args.dataset}"},
                {"title": "dataset_id", "kind": "text", "value": args.dataset},
            ],
        }
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(tpl, f)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tpl_path, 0o600)
        del pw
        del tpl

        env = os.environ.copy()
        env.setdefault("GROK_BOT_NAME", "Keelstate")
        r = subprocess.run(
            [pp_bin, "cli", "item", "create", "login", "--vault-name", vault, "--from-template", tpl_path],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if r.returncode != 0:
            raise GrailError(f"pp item create failed (rc={r.returncode}): {r.stderr.strip()[:200]}", exit_code=3, reason="pp_create_failed")
    finally:
        if os.path.exists(tpl_path):
            try:
                sz = os.path.getsize(tpl_path)
                with open(tpl_path, "r+b") as wf:
                    wf.write(b"\x00" * max(64, sz))
                    wf.flush()
                    os.fsync(wf.fileno())
            except OSError:
                pass
            try:
                os.unlink(tpl_path)
            except OSError:
                pass

    # Verify read-back through exact grailctl pp run --env-file code path by hash comparison only
    rb_hash, rb_len = _pp_readback_sha256(pp_bin, vault, item_name, cfg["runtime_dir"])
    if rb_hash != expected_hash or rb_len != pw_len:
        raise GrailError("Proton Pass read-back hash mismatch after creation!", exit_code=3, reason="pp_hash_mismatch")

    _emit({
        "ok": True,
        "dataset": args.dataset,
        "vault": vault,
        "item": item_name,
        "created": True,
        "existed": False,
        "verified": True,
        "password_len": rb_len,
        "sha256_prefix": rb_hash[:12],
        "password_ref": f"pass://{vault}/{item_name}/password",
    })
    return 0


# ---------------- Parser ----------------

def build_parser(command: Optional[str] = None) -> "argparse.ArgumentParser":
    """Stop after the selected lifecycle command. Help and unknown commands get the full CLI."""
    import argparse

    class _ReconcileParser(argparse.ArgumentParser):
        """Reconcile parser that keeps abbreviations valid before --parallel existed.

        Adding --parallel made abbreviations such as --p (previously --pp-bin)
        ambiguous, so reconcile exited 2 even without any parallel request. An
        abbreviation that is ambiguous only because of --parallel keeps its old
        meaning; --parallel itself must be spelled out or abbreviated unambiguously
        (--par...). All other abbreviations behave as before.
        """

        def _get_option_tuples(self, option_string):
            result = super()._get_option_tuples(option_string)
            if len(result) > 1:
                prefix = option_string.partition("=")[0]
                if not any(tup[1] == prefix for tup in result):
                    legacy = [tup for tup in result if tup[1] != "--parallel"]
                    if len(legacy) == 1:
                        return legacy
            return result


    p = argparse.ArgumentParser(prog="grailctl", description="Keelstate coordinator contract CLI")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add_common(sp, require_dataset: bool = True):
        sp.add_argument("--config", default=None, help="JSON/TOML config file (no secrets)")
        sp.add_argument("--r2-config", default=None, help="Optional r2-config.json path (default: ~/.config/grail/r2-config.json if present)")
        sp.add_argument("--env-file", default=None, help="Optional env-file with pass:// refs for pp run")
        sp.add_argument("--pp-bin", default=None, help="Path to Proton Pass wrapper (default: pp)")
        sp.add_argument("--registry-dir", default=None)
        sp.add_argument("--runtime-dir", default=None)
        sp.add_argument("--mount-root", default=None)
        sp.add_argument("--guard-mode", default=None, choices=["auto", "sudo", "rootless", "none"])
        sp.add_argument("--backend", default=None, choices=["s3_zerofs", "zfs"], help="Storage backend (default: s3_zerofs)")
        if require_dataset:
            sp.add_argument("--dataset", required=True)
        else:
            sp.add_argument("--dataset", default=None)
        sp.add_argument("--json", action="store_true")

    add_common(sub.add_parser("preflight", help="Check FUSE, R2 access, registry, secrets"))

    sp_pr = sub.add_parser("promote", help="Atomically advance S3 writer epoch and mount RW")
    add_common(sp_pr)
    sp_pr.add_argument("--profile", choices=["default", "mirror"], default=None,
                       help="default: durable fsync, flush every 10 s; mirror: only for copy volumes that call grailctl flush (fsync ignored, background flush every 300 s)")
    sp_pr.add_argument("--expect-epoch", type=int, default=None)
    sp_pr.add_argument("--reuse-if-owner", action="store_true", help="Reuse healthy local mount if this host is still authoritative S3 owner (0 Class A)")
    sp_pr.add_argument("--cost-tuning", action="store_true", help="Enable opt-in ZeroFS cost-tuning env knobs (single-LIST sweep, 7d sweep, 6h GC, 30s polls, CAS-gated compat skip)")
    sp_pr.add_argument("--fencing-poll-secs", type=float, default=None, help="Experimental: watchdog S3 owner.json epoch poll interval in seconds (default 0 = off; e.g. 10 shortens stale reads from ~25 s to ~7 s)")
    sp_pr.add_argument("--lease-ttl-secs", type=float, default=None, help="Fail-closed local lease TTL in seconds when S3 is unreachable (default 30.0; 0 disables)")
    sp_pr.add_argument("--takeover-hook", default=None, help="Optional command/script run on OLD host when fenced (off by default)")
    sp_pr.add_argument("--takeover-hook-timeout-secs", type=float, default=None, help="Timeout in seconds for takeover hook (default 15.0)")

    if command == "promote":
        return p

    sp_st = sub.add_parser("status", help="Show S3 authoritative owner/epoch, local mount, and R2 usage")
    add_common(sp_st)
    sp_st.add_argument("--fail-on-remote-error", action="store_true",
                       help="Still print status JSON, but exit nonzero if S3/R2 state is unavailable")

    if command == "status":
        return p

    sp_fl = sub.add_parser("flush", help="Durability barrier to S3 and confirm generation")
    add_common(sp_fl)
    sp_fl.add_argument("--epoch", type=int, default=None)
    sp_fl.add_argument("--skip-owner-update", action="store_true", help="Verify S3 ownership and flush ZeroFS durably without PUT owner.json (-1 Class A)")
    sp_fl.add_argument("--pitr-source", default=None, help="Optional local source dir for post-sync PITR snapshot hook (fail-open on PITR error)")
    sp_fl.add_argument("--pitr-tier", default=None, choices=["hot", "warm", "cold"], help="PITR snapshot tier (default: hot)")
    sp_fl.add_argument("--pitr-full", action="store_true", help="Force a new PITR generation base pack")
    sp_fl.add_argument("--pitr-force", action="store_true", help="Bypass PITR zero-delta and cadence suppression")
    sp_fl.add_argument("--pitr-interval-secs", type=int, default=None, help="Minimum seconds between PITR snapshots (cadence gate)")

    if command == "flush":
        return p

    sp_un = sub.add_parser("unmount", help="Idempotently unmount matching local mount")
    add_common(sp_un)
    sp_un.add_argument("--epoch", type=int, default=None)

    if command == "unmount":
        return p

    sp_pc = sub.add_parser("pitr-check", help="Read-only fleet check: alert if PITR ring epoch is ahead of owner.json")
    add_common(sp_pc, require_dataset=False)
    sp_pc.add_argument("--include-pitr-off", action="store_true", help="Also check existing rings on datasets where PITR is disabled")
    sp_pc.add_argument("--confirm", type=int, default=3, help="Number of consecutive checks required to confirm an epoch mismatch (default: 3)")
    sp_pc.add_argument("--interval", type=float, default=10.0, help="Seconds between confirmation checks (default: 10)")

    sp_pc.add_argument("--timeout", type=float, default=60.0, help="Overall timeout in seconds for pitr-check (default: 60; rc 9 on timeout)")
    sp_reset = sub.add_parser("pitr-reset-storage", help="Back up and clear local storage binding of an unmounted dataset; does not change S3")
    add_common(sp_reset, require_dataset=True)

    sp_rc = sub.add_parser("reconcile", help="Reconcile local registry after restart/VM replacement")
    # Python 3.11 argparse has no parser_class for subparsers; switch the class instead.
    sp_rc.__class__ = _ReconcileParser
    add_common(sp_rc, require_dataset=False)
    sp_rc.add_argument("--autostart", action="store_true")
    sp_rc.add_argument("--parallel", type=int, choices=range(1, 9), metavar="N", default=None,
                       help="Maximum datasets to restart concurrently with --autostart (1-8; default: up to 3; 1: sequential)")

    sp_us = sub.add_parser("usage", help="Show local or S3-aggregated monthly R2 Class A/B usage")
    add_common(sp_us, require_dataset=False)
    sp_us.add_argument("--aggregate", action="store_true", help="Publish host snapshot and aggregate across hosts in S3")

    sp_pp = sub.add_parser("provision-password", help="Idempotently provision per-dataset ZeroFS password in Proton Pass")
    add_common(sp_pp, require_dataset=True)
    sp_pp.add_argument("--vault", default=None, help="Proton Pass vault (default from r2-config or GRAIL_PP_VAULT)")
    sp_pp.add_argument("--item-name", default=None, help="Proton Pass item title (default: grail-zerofs-<dataset>)")

    sp_hi = sub.add_parser("history", help="Point-in-Time Recovery (PITR) via CAS-fenced Uberblock Ring + .kpack")
    hi_sub = sp_hi.add_subparsers(dest="history_cmd", required=True)

    hi_list = hi_sub.add_parser("list", help="List snapshot Uberblocks")
    add_common(hi_list)
    hi_list.add_argument("--tier", choices=["hot", "warm", "cold"], default=None)
    hi_list.add_argument("--since", default=None)
    hi_list.add_argument("--limit", type=int, default=None)
    hi_list.add_argument("--verify", action="store_true", default=True)
    hi_list.add_argument("--no-epoch-check", action="store_true")

    hi_show = hi_sub.add_parser("show", help="Show Uberblock details")
    add_common(hi_show)
    hi_show.add_argument("--at", required=True)
    hi_show.add_argument("--files", action="store_true")
    hi_show.add_argument("--diff-prev", action="store_true")
    hi_show.add_argument("--verify-chunks", action="store_true")
    hi_show.add_argument("--no-epoch-check", action="store_true")

    hi_snap = hi_sub.add_parser("snapshot", help="Take an encrypted CoW PITR snapshot")
    add_common(hi_snap)
    hi_snap.add_argument("--source", required=True)
    hi_snap.add_argument("--tier", default="hot", choices=["hot", "warm", "cold"])
    hi_snap.add_argument("--full", action="store_true")
    hi_snap.add_argument("--force", action="store_true")
    hi_snap.add_argument("--expected-epoch", type=int, default=None)
    hi_snap.add_argument("--no-epoch-check", action="store_true")

    hi_rest = hi_sub.add_parser("restore", help="Restore dataset to a point in time")
    add_common(hi_rest)
    hi_rest.add_argument("--at", required=True)
    hi_rest.add_argument("--to", dest="to_dir", default=None)
    hi_rest.add_argument("--promote", action="store_true")
    hi_rest.add_argument("--experimental-promote", action="store_true", help="Allow --promote only together with KEELSTATE_EXPERIMENTAL_PROMOTE=1")
    hi_rest.add_argument("--target", dest="target_dir", default=None)
    hi_rest.add_argument("--verify-only", action="store_true")
    hi_rest.add_argument("--dry-run", action="store_true")
    hi_rest.add_argument("--expected-epoch", type=int, default=None)
    hi_rest.add_argument("--no-epoch-check", action="store_true")

    hi_prune = hi_sub.add_parser("prune", help="GFS retention prune + fail-closed pack GC")
    add_common(hi_prune)
    hi_prune.add_argument("--keep-hot", default="24h")
    hi_prune.add_argument("--keep-daily", type=int, default=14)
    hi_prune.add_argument("--keep-weekly", type=int, default=4)
    hi_prune.add_argument("--grace", type=float, default=3600.0)
    hi_prune.add_argument("--unsafe-grace", action="store_true", help="Allow --grace below 600 s (only when no writer can be running)")
    hi_prune.add_argument("--at", default=None)
    hi_prune.add_argument("--dry-run", action="store_true")
    hi_prune.add_argument("--expected-epoch", type=int, default=None)
    hi_prune.add_argument("--no-epoch-check", action="store_true")

    sp_cad = sub.add_parser("cadence", help="Compute effective RPO sync interval and budget-guard admission decision")
    add_common(sp_cad, require_dataset=False)
    sp_cad.add_argument("--priority", action="store_true", help="Compute for priority-lane dataset")
    sp_cad.add_argument("--priority-interval-secs", type=int, default=None)
    sp_cad.add_argument("--default-interval-secs", type=int, default=None)
    sp_cad.add_argument("--headroom-factor", type=float, default=None)
    sp_cad.add_argument("--fleet-class-a", type=int, default=None, help="Override fleet Class A count (e.g. from coordinator aggregate)")
    sp_cad.add_argument("--fleet-class-b", type=int, default=None, help="Override fleet Class B count")
    sp_cad.add_argument("--active-priority-volumes", type=int, default=None)

    sp_sql = sub.add_parser("sqlite-lane", help="Optional near-real-time SQLite WAL-shipping lane to R2 (opt-in)")
    add_common(sp_sql, require_dataset=True)
    sp_sql.add_argument("--enable-sqlite-lane", action="store_true", help="Opt-in flag to activate SQLite WAL lane")
    sp_sql.add_argument("--action", choices=["sync-once", "watch", "restore", "status", "gc"], required=True)
    sp_sql.add_argument("--db", default=None, help="Path to local SQLite database (WAL mode)")
    sp_sql.add_argument("--db-id", default=None, help="Unique DB ID within the dataset (ASCII letters, digits, ._-; default: basename of --db)")
    sp_sql.add_argument("--out", default=None, help="Output path for restore")
    sp_sql.add_argument("--epoch", type=int, default=None, help="Override writer epoch")
    sp_sql.add_argument("--interval-secs", type=float, default=None, help="Watch sync interval in seconds (default: 5)")
    sp_sql.add_argument("--max-cycles", type=int, default=None, help="Stop watch after N cycles")
    sp_sql.add_argument("--verify-owner", action="store_true", help="Deprecated: write operations always verify S3 owner/epoch")
    sp_sql.add_argument("--verify-owner-every", type=int, default=None, help="Deprecated: owner check period = N x interval (N >= 1)")
    sp_sql.add_argument("--verify-owner-secs", type=float, default=None, help="Re-check S3 owner at least every N seconds while watching (default: 60)")
    sp_sql.add_argument("--init", action="store_true", help="Create the first S3 owner record (epoch 1) for this host if none exists")
    sp_sql.add_argument("--keep-previous", type=int, default=None, help="Previous generations retained besides the current one (default: 2)")
    sp_sql.add_argument("--dry-run", action="store_true", help="With --action gc, report deletions without deleting")
    sp_sql.add_argument("--no-auto-gc", action="store_true", help="Disable automatic retention GC after new base snapshots")
    sp_sql.add_argument("--no-encrypt", action="store_true", help="Disable AES-256-GCM encryption (testing only)")


    sp_repl = sub.add_parser("replicate", help="ZFS backend: replicate a dataset snapshot to a peer pool (local or SSH)")
    add_common(sp_repl, require_dataset=True)
    sp_repl.add_argument("--dst-dataset", required=True, help="Destination ZFS dataset path (e.g. tank2/ks/bot-a)")
    sp_repl.add_argument("--peer-id", required=True, help="Peer host ID for bookmark tracking")
    sp_repl.add_argument("--ssh-target", default=None, help="Optional SSH target (user@host) for remote peer")
    sp_repl.add_argument("--snapshot", default=None, help="Short snapshot name to send (creates a fresh snapshot if omitted)")
    sp_repl.add_argument("--dst-mountpoint", default=None, help="Optional destination mountpoint property")
    sp_repl.add_argument("--latency-ms", type=float, default=0.0, help="Optional userspace emulated latency (ms)")
    sp_repl.add_argument("--bandwidth-mbps", type=float, default=None, help="Optional userspace bandwidth cap (Mbps)")

    sp_ho = sub.add_parser("handover", help="ZFS backend: planned RPO=0 durable handover to a peer")
    add_common(sp_ho, require_dataset=True)
    sp_ho.add_argument("--dst-pool", required=True, help="Destination ZFS pool")
    sp_ho.add_argument("--dst-parent", default="ks", help="Destination parent dataset (default: ks)")
    sp_ho.add_argument("--dst-host", required=True, help="Destination host ID")
    sp_ho.add_argument("--dst-mount-root", required=True, help="Destination mount root")
    sp_ho.add_argument("--dst-state-dir", required=True, help="Destination epoch state dir")
    sp_ho.add_argument("--intent-dir", required=True, help="Directory for durable handover intent JSON")
    sp_ho.add_argument("--ssh-target", default=None, help="Optional SSH target for destination ZFS runner")
    sp_ho.add_argument("--transfer-id", default=None, help="Optional transfer ID (or resume existing intent)")
    sp_ho.add_argument("--distributed", action="store_true", help="Use the shared CAS witness lease (required with distributed_lease)")
    sp_ho.add_argument("--src-host", default=None, help="Current source owner host ID (distributed handover; default: witness owner)")
    sp_ho.add_argument("--src-ssh-target", default=None, help="SSH target of the source host (when running on the destination)")
    sp_ho.add_argument("--lease-group", default=None, help="Shared host/group lease key")
    sp_ho.add_argument("--lease-state-dir", default=None, help="File CAS witness directory (uses S3 CAS if omitted and configured)")
    sp_ho.add_argument("--lock-dir", default=None, help="Host-local writer lock directory")
    sp_ho.add_argument("--abort", action="store_true", help="Abort a locked (not yet transferred) shared handover")

    sp_to = sub.add_parser("takeover", help="ZFS backend: unplanned lease takeover (requires external fence hook or --manual-override)")
    add_common(sp_to, require_dataset=True)
    sp_to.add_argument("--lease-group", default=None, help="Shared host/group lease key (default: host-group-default)")
    sp_to.add_argument("--lease-state-dir", default=None, help="File CAS witness directory (uses S3 CAS if omitted and configured)")
    sp_to.add_argument("--lease-ttl-secs", type=float, default=60.0)
    sp_to.add_argument("--takeover-margin-secs", type=float, default=10.0)
    sp_to.add_argument("--fence-cmd", nargs="+", default=None, help="External STONITH command argv template ({host} {scope} {epoch})")
    sp_to.add_argument("--manual-override", action="store_true", help="Explicit operator override when no fence hook is configured")
    sp_to.add_argument("--skip-observation-after-fence", action="store_true", help="Skip monotonic wait after fence hook succeeds")
    sp_to.add_argument("--lease-only", action="store_true", help="Acquire CAS lease without mounting RW (for external supervisor)")
    sp_to.add_argument("--expected-snap-guid", default=None, help="Optional expected replicated snapshot GUID to require before takeover")
    sp_to.add_argument("--group-datasets", nargs="+", default=None, help="All datasets covered by this host/group lease watchdog")
    sp_to.add_argument("--confirm-owner", default=None, help="Owner host the operator confirmed down")
    sp_to.add_argument("--confirm-epoch", type=int, default=None, help="Epoch of the lease instance the operator confirmed down")
    sp_to.add_argument("--confirm-lease-id", default=None, help="lease_id of the lease instance the operator confirmed down")
    sp_to.add_argument("--confirm-old-owner-down", action="store_true", help="Operator attestation that the old owner is stopped (manual override only)")
    sp_to.add_argument("--old-owner-ssh-target", default=None, help="SSH target of the OLD owner, used to fence its datasets when no fence hook is configured")

    sp_rd = sub.add_parser("repl-daemon", help="ZFS backend: run periodic incremental replication loop")
    add_common(sp_rd, require_dataset=True)
    sp_rd.add_argument("--dst-dataset", required=True, help="Destination ZFS dataset path")
    sp_rd.add_argument("--peer-id", required=True, help="Peer host ID")
    sp_rd.add_argument("--ssh-target", default=None, help="Optional SSH target (user@host)")
    sp_rd.add_argument("--interval-secs", type=float, default=30.0, help="Replication interval seconds (default: 30)")
    sp_rd.add_argument("--max-cycles", type=int, default=None, help="Stop after N cycles (default: run until SIGTERM/SIGINT)")
    sp_rd.add_argument("--dst-mountpoint", default=None)

    sp_prof = sub.add_parser("zfs-profile", help="ZFS backend: list/show dataset property profiles (vendored PROPS-CANDIDATES schema 4.0) or apply one")
    add_common(sp_prof, require_dataset=False)
    sp_prof.add_argument("profile_action", choices=["list", "show", "apply"])
    sp_prof.add_argument("--profile-id", default="default", help="Profile id: default or a per-class alternative")
    sp_prof.add_argument("--target-dataset", default=None, help="Full ZFS dataset path for apply")
    sp_prof.add_argument("--execute", action="store_true", help="Apply for real (default: dry-run)")

    # Dispatched before argparse (see main()); listed here so that --help shows them.
    for _name, _help in (
        ("zfs-doctor", "ZFS backend: read-only health check (own options; see zfs-doctor --help)"),
        ("zfs-dedup-advisor", "ZFS backend: dedup/reflink advisor, advisory only (own options; see zfs-dedup-advisor --help)"),
        ("zfs-migrate", "ZFS backend: migrate one dataset between S3/ZeroFS and ZFS, experimental (see zfs-migrate --help)"),
        ("zfs-tune", "ZFS backend: ARC/property auto-tuner (see zfs-tune --help)"),
    ):
        sub.add_parser(_name, help=_help, add_help=False)

    return p


def _fast_parse(argv):
    """Accept only exact lifecycle options. Leave diagnostics and extensions to argparse."""
    from types import SimpleNamespace

    if not argv or argv[0] not in ("promote", "preflight", "status", "flush", "unmount"):
        return None
    cmd = argv[0]
    values = dict(config=None, r2_config=None, env_file=None, pp_bin=None, registry_dir=None,
                  runtime_dir=None, mount_root=None, guard_mode=None, dataset=None, json=False, backend=None)
    if cmd == "promote":
        values.update(expect_epoch=None, reuse_if_owner=False, profile=None, cost_tuning=False,
                      fencing_poll_secs=None, lease_ttl_secs=None, takeover_hook=None,
                      takeover_hook_timeout_secs=None)
    elif cmd == "status":
        values.update(fail_on_remote_error=False)
    elif cmd == "flush":
        values.update(epoch=None, skip_owner_update=False, pitr_source=None, pitr_tier=None,
                      pitr_full=False, pitr_force=False, pitr_interval_secs=None)
    elif cmd == "unmount":
        values.update(epoch=None)

    tokens = iter(argv[1:])
    for token in tokens:
        flag, sep, value = token.partition("=")
        key = flag[2:].replace("-", "_")
        if key not in values or flag != "--" + key.replace("_", "-"):
            return None
        if isinstance(values[key], bool):
            if sep:
                return None
            values[key] = True
            continue
        if not sep:
            value = next(tokens, None)
            if value is None or value.startswith("-"):
                return None
        if key in ("epoch", "expect_epoch", "pitr_interval_secs"):
            try:
                value = int(value)
            except ValueError:
                return None
        elif key.endswith("_secs"):
            return None  # delegate floating-point options
        elif key == "guard_mode" and value not in ("auto", "sudo", "rootless", "none"):
            return None
        elif key == "profile" and value not in ("default", "mirror"):
            return None
        elif key == "pitr_tier" and value not in ("hot", "warm", "cold"):
            return None
        values[key] = value
    return SimpleNamespace(cmd=cmd, **values) if values["dataset"] is not None else None


class _PitrCheckTimeout(BaseException):
    pass


_pitr_deadline = {"active": False, "timeout": 60.0}


def _validate_pitr_timeout(value) -> float:
    try:
        timeout = float(value)
    except (TypeError, ValueError):
        raise GrailError("--timeout must be a finite number > 0", exit_code=2, reason="invalid_args")
    if not math.isfinite(timeout) or timeout <= 0:
        raise GrailError("--timeout must be a finite number > 0", exit_code=2, reason="invalid_args")
    return timeout


def _backends_dir():
    from pathlib import Path as _PP
    here = _PP(__file__).resolve().parent
    for c in (here / "backends", here.parent / "lib" / "backends"):
        if c.is_dir():
            return c
    return here / "backends"


def main() -> int:
    if sys.argv[1:2] == ["zfs-tune"]:
        # ARC / property auto-tuner (vendored ks_zfs_tuner). Global ARC changes stay opt-in
        # (--allow-global-arc-change); apply is a dry run unless --execute.
        import importlib.util
        from pathlib import Path as _P
        _spec = importlib.util.spec_from_file_location("ks_zfs_tuner", _backends_dir() / "ks_zfs_tuner.py")
        _tun = importlib.util.module_from_spec(_spec)
        sys.modules["ks_zfs_tuner"] = _tun
        _spec.loader.exec_module(_tun)
        return _tun.main(sys.argv[2:])
    if sys.argv[1:2] == ["zfs-doctor"]:
        # Read-only ZFS health check (ops/ks_zfs_doctor.py); its own arguments and exit codes pass through.
        import importlib.util
        from pathlib import Path as _P
        _spec = importlib.util.spec_from_file_location("ks_zfs_doctor", _backends_dir() / "ks_zfs_doctor.py")
        _doc = importlib.util.module_from_spec(_spec)
        sys.modules["ks_zfs_doctor"] = _doc
        _spec.loader.exec_module(_doc)
        return _doc.main(sys.argv[2:])
    if sys.argv[1:2] == ["zfs-dedup-advisor"]:
        # Advisory only: dedup/reflink recommendation (rules in backends/dedup_rules.json, schema 3.0).
        # "reflink <dir>" plans extent sharing and is a dry run unless --execute is given.
        import importlib.util
        from pathlib import Path as _P
        _rest = sys.argv[2:]
        _name = "reflink_apply" if _rest[:1] == ["reflink"] else "dedup_advisor"
        if _name == "reflink_apply":
            _rest = _rest[1:]
        _spec = importlib.util.spec_from_file_location(_name, _backends_dir() / (_name + ".py"))
        _mod = importlib.util.module_from_spec(_spec)
        sys.modules[_name] = _mod
        _spec.loader.exec_module(_mod)
        return _mod.main(_rest)
    if sys.argv[1:2] == ["zfs-migrate"]:
        import importlib.util
        from pathlib import Path as _P
        from types import SimpleNamespace
        _spec = importlib.util.spec_from_file_location("ks_migrate_cli", _P(__file__).resolve().parent.parent / "tools" / "ks_migrate" / "cli.py")
        _m = importlib.util.module_from_spec(_spec)
        sys.modules["ks_migrate_cli"] = _m
        _spec.loader.exec_module(_m)
        _ctl = SimpleNamespace(_resolve_config=_resolve_config, _dataset_client=_dataset_client, _state_path=_state_path, GrailError=GrailError)
        try:
            return _m.run(sys.argv[2:], _ctl)
        except GrailError as e:
            print(json.dumps({"ok": False, "reason": e.reason, "error": str(e)}), file=sys.stderr)
            return e.exit_code
    if sys.argv[1:2] == ["sweep-orphans"]:
        _ensure_site()
        import orphan_sweeper
        from types import SimpleNamespace
        ctl = SimpleNamespace(_ensure_site=_ensure_site, _resolve_config=_resolve_config,
                              _dataset_client=_dataset_client, GrailError=GrailError,
                              r2_usage=r2_usage)
        return orphan_sweeper.cli(sys.argv[2:], ctl)
    if sys.argv[1:2] == ["history"]:
        _ensure_site()
    if sys.argv[1:2] != ["pitr-check"]:
        return _main_dispatch()
    import io
    parser = build_parser()
    # Let the normal dispatcher report argument errors.
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            pre = parser.parse_args(sys.argv[1:])
    except SystemExit:
        return _main_dispatch()
    if pre.cmd != "pitr-check":
        return _main_dispatch()
    try:
        timeout = _validate_pitr_timeout(getattr(pre, "timeout", 60.0))
    except GrailError as e:
        _emit({"ok": False, "healthy": False, "alert": True, "error": str(e),
               "reason": "invalid_args", "exit_code": 2})
        return 2

    def expired(signum, frame):
        raise _PitrCheckTimeout()

    if threading.current_thread() is not threading.main_thread():
        return _main_dispatch()

    previous = signal.signal(signal.SIGALRM, expired)
    _pitr_deadline.update(active=True, timeout=timeout)
    started = time.monotonic()
    try:
        signal.setitimer(signal.ITIMER_REAL, timeout)
        return _main_dispatch()
    except _PitrCheckTimeout:
        signal.setitimer(signal.ITIMER_REAL, 0)
        message = f"pitr_check_timeout: PITR check did not finish within {timeout:g} seconds"
        payload = {
            "ok": False, "healthy": False, "alert": True,
            "reason": "pitr_check_timeout", "message": message,
            "exit_code": PITR_TIMEOUT_RC, "timeout": timeout,
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
        if getattr(pre, "dataset", None) is not None:
            payload["dataset"] = pre.dataset
        _emit(payload)
        print(f"[grailctl] ALERT {message}", file=sys.stderr)
        return PITR_TIMEOUT_RC
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        _pitr_deadline["active"] = False



def _zfs_master_key_bytes(cfg: Dict[str, Any]) -> Optional[bytes]:
    mk = cfg.get("master_key") or cfg.get("password") or os.environ.get("GRAIL_MASTER_KEY")
    if not mk:
        return None
    if isinstance(mk, bytes):
        return mk
    return str(mk).encode("utf-8")


def _zfs_profiles() -> Dict[str, Dict[str, str]]:
    import json as _json
    from pathlib import Path as _P
    import backends as _b
    doc = _json.loads((_P(_b.__file__).resolve().parent / "props_candidates.json").read_text())
    out = {"default": dict((doc.get("default_profile") or {}).get("properties") or doc.get("universal_defaults") or {})}
    for k, v in (doc.get("per_class_alternatives") or {}).items():
        if isinstance(v, dict) and isinstance(v.get("properties"), dict):
            out[k] = dict(v["properties"])
    return out


def _dispatch_zfs_profile(args, cfg: Dict[str, Any]) -> int:
    profiles = _zfs_profiles()
    if args.profile_action == "list":
        _emit({"ok": True, "profiles": sorted(profiles)}, cfg)
        return 0
    pid = args.profile_id
    if pid not in profiles:
        raise GrailError(f"Unknown profile '{pid}'; have {sorted(profiles)}", exit_code=2, reason="unknown_profile")
    if args.profile_action == "show":
        _emit({"ok": True, "profile_id": pid, "properties": profiles[pid]}, cfg)
        return 0
    if not args.target_dataset:
        raise GrailError("zfs-profile apply requires --target-dataset", exit_code=2, reason="invalid_args")
    from backends import build_zfs_backends
    from backends.zfs_profile import TunedProfile, ZfsProfileApplier
    storage, _, _ = build_zfs_backends(cfg, "profile")
    prof = TunedProfile(pid, "props-candidates", {k: str(v) for k, v in profiles[pid].items()}, {}, {}, {})
    res = ZfsProfileApplier(storage.runner).apply([args.target_dataset], prof, execute=bool(args.execute))
    _emit({"ok": True, "profile_id": pid, **res}, cfg)
    return 0

def _ks_guard_enabled(v: Any) -> bool:
    """Opt-in for the ks_backend binding guard and the snapshot epoch_required check (off by default)."""
    if isinstance(v, bool):
        return v
    return str(v or "").strip().lower() in ("1", "true", "yes", "on")


def _enforce_ks_backend_binding(cfg: Dict[str, Any], dataset_id: Optional[str], action: str,
                               tolerate_s3_errors: bool = False) -> None:
    """Refuse promote/snapshot when the owner record binds the dataset to another backend.

    The migration tool stores the binding in owner.json extension field "ks_backend"
    (absent == legacy, no check) and sets owner to "ks-migration:<id>" while copying.
    Reads the shared S3 owner record when S3 is configured; otherwise does nothing.
    An owner record that cannot be read is a refusal (fail closed).
    """
    if not cfg.get("ks_backend_guard"):
        return
    if not dataset_id or not cfg.get("s3_endpoint") or not cfg.get("s3_url"):
        return
    try:
        rec, _ = _make_epoch_store(cfg, dataset_id).get_owner(dataset_id)
    except s3_epoch.S3EpochError:
        if tolerate_s3_errors:
            # --no-epoch-check: the operator opted out of owner-record access; keep legacy behaviour.
            return
        raise GrailError(f"Cannot read the owner record of '{dataset_id}' to check its backend binding; refusing {action}",
                         exit_code=4, reason="backend_binding_unreadable")
    except Exception as e:
        # Fail closed: an unreadable owner record may carry a binding to another backend.
        raise GrailError(f"Cannot read the owner record of '{dataset_id}' to check its backend binding; refusing {action}: {e}",
                         exit_code=4, reason="backend_binding_unreadable") from e
    _check_ks_backend_record(rec, cfg.get("backend") or "s3_zerofs", dataset_id, action)


def _check_ks_backend_record(rec: Optional[Dict[str, Any]], mine: str, dataset_id: str, action: str) -> None:
    if not isinstance(rec, dict):
        return
    if str(rec.get("owner", "")).startswith("ks-migration:"):
        raise GrailError(f"Dataset '{dataset_id}' is frozen by migration {rec.get('owner')}; refusing {action}",
                         exit_code=4, reason="migration_in_progress")
    bound = rec.get("ks_backend")
    if bound and bound != mine:
        raise GrailError(f"Dataset '{dataset_id}' is bound to backend '{bound}', this client uses '{mine}'; refusing {action}",
                         exit_code=4, reason="backend_mismatch")


def _zfs_pitr_check_dataset(cfg: Dict[str, Any], dataset_id: str) -> Dict[str, Any]:
    """Read-only ZFS health check: verify snapshot/dataset epochs are not ahead of owner record."""
    from backends import BackendError, build_zfs_backends

    base = _base_pitr_health(cfg, dataset_id)
    base["backend"] = "zfs"
    try:
        storage, epoch_auth, pitr = build_zfs_backends(cfg, dataset_id)
        owner_rec, _ = epoch_auth.get_owner(dataset_id)
        ds_path = storage.dataset_path(dataset_id)
        exists = storage.dataset_exists(ds_path)
        base["dataset_path"] = ds_path
        if owner_rec is None and not exists:
            base.update({
                "ok": True,
                "healthy": True,
                "alert": False,
                "status": "not_initialized",
                "initialized": False,
                "reason": "not_initialized",
                "message": f"ZFS dataset '{dataset_id}' is not initialized",
                "exit_code": PITR_NOT_INITIALIZED_RC,
            })
            return base
        snaps = (pitr.list_history(limit=0) or {}).get("snapshots") or []
        owner_epoch = int(owner_rec.get("epoch", 0)) if isinstance(owner_rec, dict) and owner_rec.get("epoch") is not None else 0
        max_snap_epoch = max((int(sn.get("epoch") or 0) for sn in snaps), default=0)
        ds_epoch_raw = storage.get_prop(ds_path, "org.keelstate:epoch") if exists else None
        ds_epoch = int(ds_epoch_raw) if ds_epoch_raw and str(ds_epoch_raw).isdigit() else None
        base.update({
            "owner_epoch": owner_epoch,
            "owner": owner_rec.get("owner") if isinstance(owner_rec, dict) else None,
            "dataset_epoch": ds_epoch,
            "max_snapshot_epoch": max_snap_epoch,
            "snapshot_count": len(snaps),
            "latest_snapshot": snaps[0]["short_name"] if snaps else None,
        })
        if max_snap_epoch > owner_epoch:
            base.update({
                "ok": False,
                "healthy": False,
                "alert": True,
                "reason": "ring_epoch_ahead",
                "message": (
                    f"ring_epoch_ahead: ZFS snapshot epoch {max_snap_epoch} is ahead of owner epoch "
                    f"{owner_epoch} (dataset={dataset_id})"
                ),
                "exit_code": 1,
            })
            return base
        if ds_epoch is not None and ds_epoch > owner_epoch:
            base.update({
                "ok": False,
                "healthy": False,
                "alert": True,
                "reason": "dataset_epoch_ahead",
                "message": (
                    f"dataset_epoch_ahead: ZFS dataset epoch {ds_epoch} is ahead of owner epoch "
                    f"{owner_epoch} (dataset={dataset_id})"
                ),
                "exit_code": 1,
            })
            return base
        base.update({
            "ok": True,
            "healthy": True,
            "alert": False,
            "reason": "ok",
            "message": "ok",
            "exit_code": 0,
        })
        return base
    except BackendError as e:
        base.update({
            "ok": False,
            "healthy": False,
            "alert": True,
            "reason": e.reason or "zfs_error",
            "message": str(e),
            "exit_code": e.exit_code or 6,
        })
        return base


def _fleet_all_zfs(args) -> bool:
    """True when every configured dataset resolves to backend zfs (mixed fleets keep S3 usage)."""
    raw = _load_raw_config(getattr(args, "config", None))
    ids = _configured_dataset_ids(raw)
    if not ids:
        return True
    for dsid in ids:
        c_i, _ = _resolve_config(args, dataset_override=dsid)
        if c_i.get("backend") != "zfs":
            return False
    return True


def _zfs_usage(args, cfg: Dict[str, Any]) -> int:
    """Report ZFS pool and dataset space usage (0 S3 Class A/B operations)."""
    from backends import BackendError, build_zfs_backends
    import datetime as _dt

    dataset_id = getattr(args, "dataset", None)
    try:
        storage, _, _ = build_zfs_backends(cfg, dataset_id or "usage")
        pool = storage.pool
        pool_info: Dict[str, Any] = {"pool": pool}
        pr = storage.runner.run(["zpool", "list", "-Hp", "-o", "size,alloc,free,health", pool], check=False)
        if pr.returncode == 0 and pr.stdout.strip():
            parts = pr.stdout.strip().splitlines()[0].split("	")
            if len(parts) >= 4:
                pool_info["pool_size_bytes"] = int(parts[0]) if parts[0].isdigit() else None
                pool_info["pool_alloc_bytes"] = int(parts[1]) if parts[1].isdigit() else None
                pool_info["pool_free_bytes"] = int(parts[2]) if parts[2].isdigit() else None
                pool_info["pool_health"] = parts[3]

        if dataset_id:
            ds_ids = [dataset_id]
        else:
            raw = _load_raw_config(getattr(args, "config", None))
            ds_ids = []
            for dsid in _configured_dataset_ids(raw):
                c_i, _ = _resolve_config(args, dataset_override=dsid)
                if c_i.get("backend") == "zfs":
                    ds_ids.append(dsid)

        ds_usage: List[Dict[str, Any]] = []
        total_used = 0
        total_ref = 0
        for dsid in ds_ids:
            c_i, _ = _resolve_config(args, dataset_override=dsid)
            st_i, _, _ = build_zfs_backends(c_i, dsid)
            st = st_i.status(dsid)
            used_b = int(st.get("used_bytes") or 0)
            ref_b = int(st.get("referenced_bytes") or 0)
            total_used += used_b
            total_ref += ref_b
            ds_usage.append({
                "dataset": dsid,
                "dataset_path": st.get("dataset_path"),
                "exists": bool(st.get("exists")),
                "used_bytes": used_b,
                "referenced_bytes": ref_b,
                "snapshot_count": int(st.get("snapshot_count") or 0),
            })

        month = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m")
        payload: Dict[str, Any] = {
            "ok": True,
            "backend": "zfs",
            "host_id": cfg["host_id"],
            "pool": pool,
            "local": {
                "month": month,
                "timezone": "UTC",
                "total": {"class_a": 0, "put": 0, "list": 0, "multipart": 0, "class_b": 0, "delete": 0},
                "budget_state": "ok",
            },
            "zfs_usage": {
                **pool_info,
                "total_used_bytes": total_used,
                "total_referenced_bytes": total_ref,
                "datasets": ds_usage,
            },
        }
        if getattr(args, "aggregate", False):
            payload["aggregate_skipped"] = "zfs_local_only"
        _emit(payload, cfg)
        return 0
    except BackendError as e:
        raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e


def _dispatch_zfs_backend(args, cfg: Dict[str, Any], ds: Dict[str, Any]) -> int:
    from backends import BackendError, build_zfs_backends

    if args.cmd == "pitr-check":
        return cmd_pitr_check(args, cfg, ds)
    if args.cmd == "usage":
        if getattr(args, "dataset", None) is None and not _fleet_all_zfs(args):
            return cmd_usage(args, cfg, ds)
        return _zfs_usage(args, cfg)

    dataset_id = getattr(args, "dataset", None)
    if not dataset_id:
        raise GrailError("ZFS backend requires --dataset", exit_code=2, reason="invalid_args")
    try:
        storage, epoch_auth, pitr = build_zfs_backends(cfg, dataset_id)
        mk = _zfs_master_key_bytes(cfg)
        pitr.master_key = mk

        if args.cmd == "preflight":
            res = storage.preflight(dataset_id)
            _emit(res, cfg)
            return 0

        if args.cmd == "promote":
            _enforce_ks_backend_binding(cfg, dataset_id, "promote")
            # P0 #7: Refuse unsupervised local-only promote when distributed lease mode is configured!
            zfs_cfg = cfg.get("zfs") or {}
            if zfs_cfg.get("distributed_lease") or zfs_cfg.get("lease_state_dir") or zfs_cfg.get("lease_group"):
                raise GrailError(
                    "Local one-shot promote is disabled when distributed leasing is configured; "
                    "use supervised lease takeover/handover so the shared witness and watchdog enforce single-writer safety",
                    exit_code=2, reason="distributed_lease_required",
                )
            if storage.encryption_enabled and mk is not None:
                storage.validate_key(dataset_id, mk)
            rec, etag = epoch_auth.promote_epoch(
                dataset_id,
                cfg["host_id"],
                expect_epoch=getattr(args, "expect_epoch", None),
            )
            try:
                mnt_res = storage.promote_mount(
                    dataset_id,
                    cfg["host_id"],
                    int(rec["epoch"]),
                    rec["promote_id"],
                    mk,
                )
            except Exception:
                epoch_auth.rollback_epoch(dataset_id, etag, epoch_auth.last_replaced_rec)
                raise
            _emit({**mnt_res, "owner_record": rec}, cfg)
            return 0

        if args.cmd == "flush":
            rec, _ = epoch_auth.get_owner(dataset_id)
            if rec is None:
                raise GrailError(f"Dataset '{dataset_id}' has no owner record; promote first", exit_code=4, reason="not_promoted")
            sqlite_dbs = ds.get("sqlite_dbs") if isinstance(ds.get("sqlite_dbs"), list) else None
            res = storage.flush(
                dataset_id,
                cfg["host_id"],
                int(rec["epoch"]),
                rec.get("promote_id", ""),
                tier="hot",
                sqlite_dbs=sqlite_dbs,
            )
            _emit(res, cfg)
            return 0

        if args.cmd == "unmount":
            rec, _ = epoch_auth.get_owner(dataset_id)
            epoch = int(rec["epoch"]) if rec else 0
            flush_first = not bool(getattr(args, "no_flush", False))
            res = storage.unmount(dataset_id, cfg["host_id"], epoch, flush_first=flush_first)
            _emit(res, cfg)
            return 0

        if args.cmd == "status":
            res = storage.status(dataset_id)
            _emit(res, cfg)
            return 0

        if args.cmd == "history":
            action = args.history_cmd
            promote_restore = action == "restore" and getattr(args, "promote", False)
            if promote_restore and not (
                getattr(args, "experimental_promote", False)
                and os.environ.get("KEELSTATE_EXPERIMENTAL_PROMOTE") == "1"
            ):
                raise GrailError(
                    "in-place promote disabled in v1; restore into a new path and swap manually after unmount",
                    exit_code=2,
                    reason="promote_disabled_v1",
                )
            _zc = cfg.get("zfs") or {}
            if promote_restore and (_zc.get("distributed_lease") or _zc.get("lease_state_dir") or _zc.get("lease_group")):
                raise GrailError(
                    "In-place restore promote is disabled under distributed leasing; restore to a new path instead",
                    exit_code=2, reason="distributed_lease_required",
                )
            check_epoch = not bool(getattr(args, "no_epoch_check", False))
            expected_epoch = getattr(args, "expected_epoch", None)
            if expected_epoch is None and check_epoch and action == "snapshot":
                # Use the epoch recorded when this host promoted the dataset, not the current owner epoch.
                _ds = storage.dataset_path(dataset_id)
                if storage.dataset_exists(_ds):
                    _loc = storage.get_prop(_ds, "org.keelstate:epoch")
                    if _loc.isdigit() and int(_loc) > 0:
                        expected_epoch = int(_loc)
                if expected_epoch is None:
                    raise GrailError(f"history snapshot for '{dataset_id}' requires the writer's epoch "
                                     "(no epoch on the ZFS dataset and no --expected-epoch)", exit_code=4, reason="epoch_required")
            if expected_epoch is None and check_epoch and action in ("snapshot", "restore", "prune"):
                rec, _ = epoch_auth.get_owner(dataset_id)
                if rec is not None:
                    expected_epoch = int(rec["epoch"])
            if action == "list":
                res = pitr.list_history(tier=args.tier, since=args.since, limit=args.limit, verify=args.verify)
            elif action == "show":
                res = pitr.show_snapshot(args.at, include_files=args.files, diff_prev=args.diff_prev, verify_chunks=args.verify_chunks)
            elif action == "snapshot":
                _enforce_ks_backend_binding(cfg, dataset_id, "history snapshot")
                res = pitr.snapshot(getattr(args, "source", "") or "", tier=args.tier, full=args.full, force=args.force, expected_epoch=expected_epoch)
            elif action == "restore":
                res = pitr.restore(
                    args.at,
                    to_dir=args.to_dir,
                    promote=args.promote,
                    target_dir=args.target_dir,
                    verify_only=args.verify_only,
                    dry_run=args.dry_run,
                    expected_epoch=expected_epoch,
                )
            elif action == "prune":
                res = pitr.prune(
                    keep_hot=args.keep_hot,
                    keep_daily=args.keep_daily,
                    keep_weekly=args.keep_weekly,
                    grace_secs=args.grace,
                    unsafe_grace=bool(getattr(args, "unsafe_grace", False)),
                    pin_selector=args.at,
                    dry_run=args.dry_run,
                    expected_epoch=expected_epoch,
                )
            else:
                raise GrailError(f"Unknown history subcommand: {action}", exit_code=2, reason="invalid_args")
            _emit({"ok": True, "action": f"history.{action}", "dataset": dataset_id, **res}, cfg)
            return 0


        if args.cmd == "replicate":
            from backends.zfs_repl import SshZfsRunner, ZfsReplicator
            from backends.base import make_snapshot_name
            src_ds = storage.dataset_path(dataset_id)
            snap_short = getattr(args, "snapshot", None)
            if not snap_short:
                ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                snap_short = f"ks-repl-{ts}"
                # Names carry a one-second timestamp: a second replicate in the same second
                # collided ("dataset already exists"). Retry with -r2, -r3, ... like PITR snapshots.
                snap_short = storage._create_snapshot_unique(
                    make_snapshot_name(src_ds, snap_short), []).split("@", 1)[1]
            use_sudo = bool((cfg.get("zfs") or {}).get("use_sudo", False))
            dst_runner = SshZfsRunner(args.ssh_target, use_sudo=use_sudo) if args.ssh_target else storage.runner
            try:
                repl = ZfsReplicator(src_runner=storage.runner, dst_runner=dst_runner)
                use_raw = storage.get_prop(src_ds, "encryption") not in ("", "-", "off")
                res = repl.replicate_snapshot(
                    src_ds=src_ds,
                    dst_ds=args.dst_dataset,
                    snap_short=snap_short,
                    peer_id=args.peer_id,
                    raw=use_raw,
                    dst_mountpoint=args.dst_mountpoint,
                    latency_ms=float(args.latency_ms or 0.0),
                    bandwidth_mbps=args.bandwidth_mbps,
                )
            finally:
                if isinstance(dst_runner, SshZfsRunner):
                    dst_runner.close()
            _emit(res, cfg)
            return 0

        if args.cmd == "handover":
            zfs_cfg = cfg.get("zfs") or {}
            distributed = bool(getattr(args, "distributed", False) or zfs_cfg.get("distributed_lease")
                               or zfs_cfg.get("lease_state_dir") or zfs_cfg.get("lease_group")
                               or getattr(args, "lease_state_dir", None) or getattr(args, "lease_group", None)
                               or getattr(args, "abort", False) or getattr(args, "src_host", None)
                               or getattr(args, "src_ssh_target", None))
            from backends.zfs import LocalZfsEpochAuthority, ZfsStorageBackend
            from backends.zfs_repl import SshZfsRunner, ZfsReplicator
            use_sudo = bool(zfs_cfg.get("use_sudo", False))
            if distributed:
                from backends.zfs_group import SharedWitnessPlannedHandover, remote_source_lock
                from backends.zfs_lease import FileCasRecordStore, LeaseEpochAuthority, S3EpochCasRecordStore
                if args.lease_state_dir or zfs_cfg.get("lease_state_dir"):
                    store = FileCasRecordStore(args.lease_state_dir or zfs_cfg.get("lease_state_dir"))
                elif cfg.get("s3_endpoint") and cfg.get("bucket") and cfg.get("access_key") and cfg.get("secret_key"):
                    store = S3EpochCasRecordStore(_make_epoch_store(cfg, dataset_id))
                else:
                    raise GrailError("Distributed handover requires a shared witness (S3 config or --lease-state-dir)",
                                     exit_code=2, reason="missing_shared_witness")
                lgroup = args.lease_group or zfs_cfg.get("lease_group") or "host-group-default"
                auth = LeaseEpochAuthority(store, lease_group=lgroup)
                lock_dir = args.lock_dir or os.path.join(cfg.get("registry_dir", "/tmp"), "zfs-writer-locks")
                src_runner = SshZfsRunner(args.src_ssh_target, use_sudo=use_sudo) if args.src_ssh_target else storage.runner
                dst_runner = SshZfsRunner(args.ssh_target, use_sudo=use_sudo) if args.ssh_target else storage.runner
                try:
                    src_storage = storage if src_runner is storage.runner else ZfsStorageBackend(
                        runner=src_runner, epoch_authority=epoch_auth, pool=storage.pool,
                        parent_dataset=storage.parent_dataset, mount_root=storage.mount_root, zfs_cfg=zfs_cfg)
                    dst_storage = ZfsStorageBackend(
                        runner=dst_runner, epoch_authority=LocalZfsEpochAuthority(args.dst_state_dir), pool=args.dst_pool,
                        parent_dataset=args.dst_parent, mount_root=args.dst_mount_root, zfs_cfg=zfs_cfg)
                    cur, _ = auth.get_owner(lgroup)
                    src_host = args.src_host or (cur or {}).get("prev_owner" if (cur or {}).get("owner") == args.dst_host else "owner")
                    if not src_host:
                        raise GrailError("Cannot determine source host; pass --src-host", exit_code=2, reason="invalid_args")
                    if not args.src_ssh_target and src_host != cfg.get("host_id"):
                        raise GrailError(
                            "Distributed handover from a host other than the source requires --src-ssh-target so the "
                            "source writer lock can be held while fencing the source",
                            exit_code=2, reason="missing_source_lock")
                    repl = ZfsReplicator(src_runner=src_runner, dst_runner=dst_runner)
                    sho = SharedWitnessPlannedHandover(
                        intent_dir=args.intent_dir, authority=auth, scope=lgroup, src_storage=src_storage,
                        dst_storage=dst_storage, src_host=src_host, dst_host=args.dst_host, replicator=repl,
                        lock_dir=lock_dir, master_key=mk,
                        source_lock=(remote_source_lock(args.src_ssh_target, lock_dir,
                                                        lgroup, use_sudo=use_sudo) if args.src_ssh_target else None))
                    tid = args.transfer_id
                    if args.abort:
                        if not tid:
                            raise GrailError("--abort requires --transfer-id", exit_code=2, reason="invalid_args")
                        res = sho.abort(tid)
                    elif tid and sho._intent_path(tid).exists():
                        res = sho.resume(tid)
                    else:
                        res = sho.start(transfer_id=tid)
                finally:
                    if isinstance(src_runner, SshZfsRunner):
                        src_runner.close()
                _emit(res, cfg)
                sess = getattr(sho, "dst_session", None)
                if sess is None or res.get("state") != "committed":
                    if isinstance(dst_runner, SshZfsRunner):
                        dst_runner.close()
                    return 0
                stop_ev = threading.Event()
                def _sig(signum, frame):
                    stop_ev.set()
                if threading.current_thread() is threading.main_thread():
                    signal.signal(signal.SIGTERM, _sig)
                    signal.signal(signal.SIGINT, _sig)
                try:
                    while sess.supervision_ok() and not stop_ev.is_set():
                        stop_ev.wait(timeout=0.5)
                finally:
                    try:
                        released = sess.release()
                    except Exception:
                        released = False
                    if isinstance(dst_runner, SshZfsRunner):
                        dst_runner.close()
                return 0 if released else 6
            raise GrailError("Legacy local-file planned handover was removed; use distributed handover with a shared witness (--distributed)",
                             exit_code=2, reason="legacy_handover_removed")
        if args.cmd == "takeover":
            from backends.zfs_lease import (
                CommandFenceHook, FileCasRecordStore, LeaseEpochAuthority, LeasePolicy,
                S3EpochCasRecordStore, ZfsLeaseWatchdog,
            )
            if args.lease_state_dir or (cfg.get("zfs") or {}).get("lease_state_dir"):
                store = FileCasRecordStore(args.lease_state_dir or (cfg.get("zfs") or {}).get("lease_state_dir"))
            elif cfg.get("s3_endpoint") and cfg.get("bucket") and cfg.get("access_key") and cfg.get("secret_key"):
                store = S3EpochCasRecordStore(_make_epoch_store(cfg, dataset_id))
            else:
                raise GrailError(
                    "Distributed takeover requires a shared witness: configure S3 credentials/bucket or pass --lease-state-dir",
                    exit_code=2, reason="missing_shared_witness",
                )
            # P0 #5 & #6: Verify valid standby replica provenance (no auto-create, no partial receive, managed snapshot/GUID)
            ds_path = storage.dataset_path(dataset_id)
            def _verify_replica_ready() -> None:
                if not storage.dataset_exists(ds_path):
                    raise GrailError(
                        f"Cannot takeover '{dataset_id}': local replica dataset '{ds_path}' does not exist",
                        exit_code=6, reason="missing_replica",
                    )
                rt = storage.get_prop(ds_path, "receive_resume_token")
                if rt not in ("", "-"):
                    raise GrailError(
                        f"Cannot takeover '{dataset_id}': local replica '{ds_path}' has an incomplete partial receive",
                        exit_code=6, reason="incomplete_replica",
                    )
                if storage.get_prop(ds_path, "readonly") != "on":
                    raise GrailError(
                        f"Cannot takeover '{dataset_id}': local dataset '{ds_path}' is not readonly=on standby",
                        exit_code=6, reason="not_standby_replica",
                    )
                snap_chk = storage.runner.run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", ds_path], check=False)
                snaps = [l.split("\t") for l in snap_chk.stdout.splitlines() if "\t" in l]
                ks_snaps = [(n, g) for n, g in snaps if "@" in n and n.split("@", 1)[1].startswith("ks-")]
                if snap_chk.returncode != 0 or not ks_snaps:
                    raise GrailError(
                        f"Cannot takeover '{dataset_id}': local replica '{ds_path}' has no managed Keelstate snapshots",
                        exit_code=6, reason="empty_replica",
                    )
                want_guid = getattr(args, "expected_snap_guid", None)
                if want_guid and ks_snaps[-1][1].strip() != want_guid:
                    raise GrailError(
                        f"Cannot takeover '{dataset_id}': replica head snapshot GUID {ks_snaps[-1][1].strip()} != expected {want_guid}",
                        exit_code=6, reason="replica_guid_mismatch",
                    )

            _verify_replica_ready()
            storage.auto_create = False
            ttl = float(args.lease_ttl_secs)
            pol = LeasePolicy(
                lease_ttl_secs=ttl,
                renew_interval_secs=round(ttl / 3.0, 2),
                safety_margin_secs=round(ttl / 6.0, 2),
                takeover_margin_secs=float(args.takeover_margin_secs),
            )
            if getattr(args, "fence_cmd", None):
                raise GrailError("Automatic hook-driven unplanned takeover is out of scope; unplanned takeover is operator-confirmed only (--manual-override --confirm-old-owner-down)",
                                 exit_code=2, reason="unsupported_fence")
            if not getattr(args, "confirm_old_owner_down", False):
                raise GrailError("Unplanned takeover requires explicit operator confirmation that the old holder is stopped (--confirm-old-owner-down)",
                                 exit_code=2, reason="operator_confirmation_required")
            fhook = None
            lgroup = args.lease_group or (cfg.get("zfs") or {}).get("lease_group") or "host-group-default"
            auth = LeaseEpochAuthority(store, pol, lease_group=lgroup, fence_hook=fhook)
            from backends.zfs_group import LeaseSession, fence_datasets, unplanned_takeover_fenced
            from backends.zfs import ZfsStorageBackend as _ZSB
            ZfsStorageBackend = _ZSB
            lock_dir = os.path.join(cfg.get("registry_dir", "/tmp"), "zfs-writer-locks")
            if getattr(args, "old_owner_ssh_target", None):
                raise GrailError("Cooperative SSH fencing of the old owner is not accepted; use --fence-cmd that stops the holder or --confirm-old-owner-down",
                                 exit_code=2, reason="unsupported_fence")
            rec, _etag, ls = unplanned_takeover_fenced(
                authority=auth, scope_hint=dataset_id, host_id=cfg["host_id"],
                manual_override=bool(args.manual_override),
                operator_confirmed_old_owner_down=bool(getattr(args, "confirm_old_owner_down", False)),
                confirmed_owner=getattr(args, "confirm_owner", None),
                confirmed_epoch=getattr(args, "confirm_epoch", None),
                confirmed_lease_id=getattr(args, "confirm_lease_id", None),
            )
            if getattr(args, "lease_only", False):
                _emit({"ok": True, "action": "takeover.lease_only", "dataset": dataset_id, "owner_record": rec, "lease_group": lgroup}, cfg)
                return 0
            members = sorted(rec.get("datasets") or [])
            if members and args.group_datasets and sorted(set(args.group_datasets)) != members:
                raise GrailError(f"Partial takeover refused: --group-datasets {sorted(set(args.group_datasets))} != witness group {members}",
                                 exit_code=6, reason="partial_group")
            group_ds = members or sorted(set(args.group_datasets or []) | {dataset_id})
            if dataset_id not in group_ds:
                raise GrailError(f"Dataset '{dataset_id}' is not a member of witness group {group_ds}", exit_code=6, reason="not_group_member")
            heads = rec.get("heads") or {}
            for gds in group_ds:
                gp_ = storage.dataset_path(gds)
                if not storage.dataset_exists(gp_):
                    raise GrailError(f"Cannot takeover group: replica '{gp_}' missing", exit_code=6, reason="missing_replica")
                if storage.get_prop(gp_, "receive_resume_token") not in ("", "-"):
                    raise GrailError(f"Cannot takeover group: replica '{gp_}' has an incomplete receive", exit_code=6, reason="incomplete_replica")
                sc = storage.runner.run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", gp_], check=False)
                rows = [l.split("\t") for l in sc.stdout.splitlines() if "\t" in l]
                if sc.returncode != 0 or not rows or not rows[-1][0].split("@", 1)[-1].startswith("ks-"):
                    raise GrailError(f"Cannot takeover group: replica '{gp_}' head is not a managed ks-* snapshot", exit_code=6, reason="unmanaged_head")
                written = storage.get_prop(gp_, "written")
                if written not in ("0", "0B"):
                    raise GrailError(f"Cannot takeover group: replica '{gp_}' diverged from its head snapshot (written={written})",
                                     exit_code=6, reason="replica_diverged")
                if gds in heads and rows[-1][1].strip() != str(heads[gds]):
                    raise GrailError(f"Cannot takeover group: replica '{gp_}' head GUID {rows[-1][1].strip()} != witness head {heads[gds]}",
                                     exit_code=6, reason="replica_guid_mismatch")
            session = LeaseSession(authority=auth, storage=storage, record=rec, lease=ls, lock_dir=lock_dir,
                                   datasets=group_ds, master_key=mk)
            session.datasets = group_ds
            session.start()
            stop_ev = threading.Event()
            def _on_sig(signum, frame):
                stop_ev.set()
            if threading.current_thread() is threading.main_thread():
                signal.signal(signal.SIGTERM, _on_sig)
                signal.signal(signal.SIGINT, _on_sig)
            activated = []
            try:
                for gds in group_ds:
                    gp = storage.dataset_path(gds)
                    if not storage.dataset_exists(gp):
                        raise GrailError(f"Cannot takeover group: replica '{gp}' missing", exit_code=6, reason="missing_replica")
                    session.activate_rw(gds)
                    activated.append(gds)
            except Exception:
                fence_datasets(storage, group_ds)
                try:
                    session.release()
                except Exception:
                    session.stop_watchdog()
                raise
            try:
                _emit({"ok": True, "action": "takeover", "dataset": dataset_id, "owner_record": rec,
                       "lease_group": lgroup, "watchdog_active": True, "group_datasets": group_ds, "activated": activated}, cfg)
                while not session.watchdog.fenced and not stop_ev.is_set():
                    stop_ev.wait(timeout=0.5)
            finally:
                released = False
                try:
                    released = session.release()
                except Exception:
                    released = False
            return 0 if released else 6

        if args.cmd == "repl-daemon":
            from backends.zfs_daemon import ZfsReplicationDaemon
            from backends.zfs_repl import SshZfsRunner, ZfsReplicator
            use_sudo = bool((cfg.get("zfs") or {}).get("use_sudo", False))
            dst_runner = SshZfsRunner(args.ssh_target, use_sudo=use_sudo) if args.ssh_target else storage.runner
            try:
                repl = ZfsReplicator(src_runner=storage.runner, dst_runner=dst_runner)
                _zc = cfg.get("zfs") or {}
                if _zc.get("distributed_lease") or _zc.get("lease_state_dir") or _zc.get("lease_group"):
                    from backends.zfs_lease import FileCasRecordStore as _F, LeaseEpochAuthority as _L, S3EpochCasRecordStore as _S
                    if _zc.get("lease_state_dir"):
                        _store = _F(_zc["lease_state_dir"])
                    elif cfg.get("s3_endpoint") and cfg.get("bucket") and cfg.get("access_key") and cfg.get("secret_key"):
                        _store = _S(_make_epoch_store(cfg, dataset_id))
                    else:
                        raise GrailError("Distributed replication requires a shared witness", exit_code=2, reason="missing_shared_witness")
                    repl.dst_witness = (_L(_store, lease_group=_zc.get("lease_group") or "host-group-default"),
                                        _zc.get("lease_group") or "host-group-default")
                daemon = ZfsReplicationDaemon(
                    dataset=dataset_id, src_storage=storage, dst_ds=args.dst_dataset,
                    peer_id=args.peer_id, replicator=repl,
                    interval_secs=float(args.interval_secs), dst_mountpoint=args.dst_mountpoint,
                )
                res = daemon.run_forever(max_cycles=args.max_cycles)
            finally:
                if isinstance(dst_runner, SshZfsRunner):
                    dst_runner.close()
            _emit(res, cfg)
            return 0 if res.get("ok") else 6

        raise GrailError(
            f"Command '{args.cmd}' is not supported on backend='zfs'",
            exit_code=2,
            reason="unsupported_for_backend",
        )
    except BackendError as e:
        raise GrailError(str(e), exit_code=e.exit_code, reason=e.reason) from e

def _main_dispatch() -> int:
    try:
        args = _fast_parse(sys.argv[1:])
        if args is None:
            args = build_parser().parse_args()
    except SystemExit as e:
        return int(e.code) if isinstance(e.code, int) else 2

    cfg = None
    try:
        cfg, ds = _resolve_config(args)
        _maybe_reexec_via_pp(args, cfg, ds)
        if _config_warnings:
            _emit_config_warnings(cfg)
        # SEC-01: reject unsafe dataset identifiers before any command builds local or S3 paths.
        if getattr(args, "dataset", None) is not None:
            _validate_dataset_id(args.dataset)
        if args.cmd != "preflight" and os.path.lexists(cfg["registry_dir"]):
            lib.ensure_registry_dir(cfg["registry_dir"], create=False)
        if args.cmd == "zfs-profile":
            return _dispatch_zfs_profile(args, cfg)
        if cfg.get("backend") == "zfs":
            return _dispatch_zfs_backend(args, cfg, ds)
        if args.cmd == "preflight":
            return cmd_preflight(args, cfg, ds)
        if args.cmd == "promote":
            return cmd_promote(args, cfg, ds)
        if args.cmd == "pitr-reset-storage":
            return cmd_pitr_reset_storage(args, cfg, ds)
        if args.cmd == "status":
            return cmd_status(args, cfg, ds)
        if args.cmd == "flush":
            return cmd_flush(args, cfg, ds)
        if args.cmd == "unmount":
            return cmd_unmount(args, cfg, ds)
        if args.cmd == "reconcile":
            return cmd_reconcile(args, cfg, ds)
        if args.cmd == "pitr-check":
            return cmd_pitr_check(args, cfg, ds)
        if args.cmd == "usage":
            return cmd_usage(args, cfg, ds)
        if args.cmd == "provision-password":
            return cmd_provision_password(args, cfg, ds)
        if args.cmd == "history":
            return cmd_history(args, cfg, ds)

        if args.cmd == "cadence":
            return cmd_cadence(args, cfg, ds)
        if args.cmd == "sqlite-lane":
            return cmd_sqlite_lane(args, cfg, ds)
        raise GrailError(f"Unknown command: {args.cmd}", exit_code=2, reason="invalid_args")
    except (lib.LockTimeout, lib.RetirementUnconfirmed, lib.StorageBindingError) as e:
        _emit({"ok": False, "alert": True, "reason": e.reason, "error": str(e), "exit_code": e.exit_code}, cfg)
        return e.exit_code
    except GrailError as e:
        payload = {"ok": False, "error": str(e), "exit_code": e.exit_code}
        if e.reason:
            payload["reason"] = e.reason
        payload.update(e.extra)
        _emit(payload, cfg)
        print(f"[grailctl] ERROR rc={e.exit_code}: {lib.redact_secrets(str(e), cfg)}", file=sys.stderr)
        return e.exit_code
    except s3_epoch.S3EpochError as e:
        payload = {"ok": False, "error": str(e), "exit_code": e.exit_code, "reason": "s3_error"}
        _emit(payload, cfg)
        print(f"[grailctl] S3 ERROR rc={e.exit_code}: {lib.redact_secrets(str(e), cfg)}", file=sys.stderr)
        return e.exit_code
    except r2_usage.CorruptUsageLedgerError as e:
        payload = {"ok": False, "error": str(e), "exit_code": 5, "reason": "corrupt_usage_ledger"}
        _emit(payload, cfg)
        print(f"[grailctl] LEDGER ERROR rc=5: {lib.redact_secrets(str(e), cfg)}", file=sys.stderr)
        return 5
    except Exception as e:
        payload = {"ok": False, "error": str(e), "exit_code": 6, "reason": "internal_error"}
        _emit(payload, cfg)
        print(f"[grailctl] INTERNAL ERROR: {lib.redact_secrets(str(e), cfg)}", file=sys.stderr)
        return 6


if __name__ == "__main__":
    sys.exit(main())
