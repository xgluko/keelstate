#!/usr/bin/env python3
"""grailctl zfs-migrate: move one dataset between the S3/ZeroFS backend and the native ZFS backend.

Dry-run by default: reads the owner record binding and both histories and prints the plan without
writing anything. --execute performs fence, copy, verify and cutover (migrate_v2.Migrator).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "lib"))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="grailctl zfs-migrate",
                                description="Migrate one dataset between S3/ZeroFS and native ZFS. Dry-run unless --execute.")
    p.add_argument("--dataset", required=True, help="dataset id")
    p.add_argument("--to", choices=["zfs", "s3_zerofs"], default=None, help="target backend (required unless --abort)")
    p.add_argument("--abort", action="store_true",
                   help="release a dataset left fenced by an interrupted migration (owner ks-migration:<id>, state copying); "
                        "restores the previous owner, deletes nothing; dry-run unless --execute")
    p.add_argument("--pool", default=None, help="ZFS pool (default: zfs.pool from config)")
    p.add_argument("--parent-dataset", default=None, help="ZFS parent dataset (default: zfs.parent_dataset or 'bots')")
    p.add_argument("--zfs-mountpoint", default=None, help="mountpoint of the ZFS dataset (default: <mount_root>/<dataset>)")
    p.add_argument("--live-src", default=None, help="directory of the quiesced live view on the source backend")
    p.add_argument("--target-live", default=None, help="directory for the target live view (ZFS->S3: staging dir loaded into ZeroFS)")
    p.add_argument("--work-dir", default=None, help="working directory for journal and staging (default: temporary)")
    p.add_argument("--sudo", action="store_true", help="run zfs commands through sudo -n")
    p.add_argument("--target-owner", default=None, help="owner host id to record at cutover")
    p.add_argument("--execute", action="store_true", help="perform the migration (default: dry-run)")
    p.add_argument("--source-quiesced", action="store_true",
                   help="confirm the source writer is stopped (unmounted / watchdog stopped); required with --execute")
    p.add_argument("--allow-plaintext-target", action="store_true",
                   help="allow migrating an encrypted source into an unencrypted ZFS dataset")
    p.add_argument("--json", action="store_true", help="JSON output")
    p.add_argument("--experimental", action="store_true",
                   help="required with --execute: zfs-migrate is experimental (ZFS->S3 does not load the migrated "
                        "live view into the ZeroFS volume)")
    p.add_argument("--target-s3-prefix", default=None,
                   help="ZFS->S3: prefix for the target PITR copy (default: the dataset prefix; must be empty). "
                        "The owner record stays under the dataset prefix.")
    return p


def _abort(o, ctl, ns, s3_epoch, mv) -> int:
    """Release a stuck ks-migration fence. Only before cutover (state copying); never deletes data."""
    cfg, _ds = ctl._resolve_config(ns)
    es = s3_epoch.EpochStore(ctl._dataset_client(cfg, o.dataset), base_prefix=cfg["prefix"])
    bind = mv.OwnerBinding(es, o.dataset)
    rec = bind.read()
    mig = rec.get(mv.MIGRATION_FIELD) or {}
    owner = str(rec.get("owner", ""))
    out = {"ok": False, "dataset": o.dataset, "action": "abort", "dry_run": not o.execute,
           "owner": owner, "migration": mig, "ks_backend": rec.get(mv.BINDING_FIELD)}
    if not owner.startswith(mv.MIGRATION_OWNER_PREFIX):
        out.update(reason="not_fenced", error="owner is not a ks-migration sentinel; nothing to release")
    elif mig.get("state") != "copying" or owner != mv.MIGRATION_OWNER_PREFIX + str(mig.get("id")):
        out.update(reason="abort_unsafe", error="migration is not in the pre-cutover copying state; refusing to change the owner")
    elif not mig.get("prev_owner"):
        out.update(reason="abort_unsafe", error="previous owner is not recorded; refusing")
    elif o.execute and not o.source_quiesced:
        out.update(reason="source_not_quiesced", error="--abort --execute requires --source-quiesced: confirm no migration process is running")
    else:
        out.update(ok=True, restore_owner=mig.get("prev_owner"))
        if o.execute:
            rec2 = bind.unfence(str(mig.get("id")))
            out["owner_after"] = rec2.get("owner")
            out["ok"] = rec2.get("owner") == mig.get("prev_owner")
    print(json.dumps(out, indent=2, default=str))
    return 0 if out["ok"] else 4


def run(argv, ctl) -> int:
    o = build_parser().parse_args(argv)
    import pitr_lib
    import s3_epoch
    from adapters import S3PitrAdapter, ZfsCommandAdapter, SubprocessRunner
    import migrate_v2 as mv

    ns = argparse.Namespace(dataset=o.dataset, config=None, r2_config=None, env_file=None, pp_bin=None,
                            registry_dir=None, runtime_dir=None, mount_root=None, guard_mode=None,
                            backend=None, json=o.json, cmd="zfs-migrate")
    if o.execute:
        # Migration (and --abort --execute) rewrites the owner record's backend binding. With the
        # ks_backend guard off, promote/snapshot/mount ignore that binding, so executing is refused.
        try:
            _gcfg, _ = ctl._resolve_config(ns)
            _guard_on = bool(_gcfg.get("ks_backend_guard"))
        except Exception:
            _guard_on = os.environ.get("GRAIL_KS_BACKEND_GUARD", "").strip().lower() in ("1", "true", "yes", "on")
        if not _guard_on:
            raise ctl.GrailError("zfs-migrate --execute requires the backend binding guard: set ks_backend_guard: true "
                                 "in the config or GRAIL_KS_BACKEND_GUARD=1; dry-run is available",
                                 exit_code=2, reason="backend_guard_required")
    if o.abort:
        return _abort(o, ctl, ns, s3_epoch, mv)
    if o.execute and not o.experimental:
        raise ctl.GrailError("zfs-migrate --execute is experimental and requires --experimental", exit_code=2,
                             reason="experimental_opt_in_required")
    if o.to is None:
        raise ctl.GrailError("zfs-migrate needs --to (or --abort)", exit_code=2, reason="invalid_args")
    if o.to == "s3_zerofs" and o.execute:
        raise ctl.GrailError("ZFS->S3 execution is disabled: the migrated live view is not loaded into the ZeroFS volume; "
                             "dry-run is available", exit_code=2, reason="zfs_to_s3_disabled")
    cfg, _ds = ctl._resolve_config(ns)
    zfs_cfg = cfg.get("zfs") or {}
    pool = o.pool or zfs_cfg.get("pool")
    if not pool:
        raise ctl.GrailError("zfs-migrate needs a ZFS pool: pass --pool or set zfs.pool in config",
                             exit_code=2, reason="invalid_args")
    parent = o.parent_dataset or zfs_cfg.get("parent_dataset", "bots")
    zfs_ds = f"{pool}/{parent}/{o.dataset}"
    zfs_mnt = o.zfs_mountpoint or os.path.join(cfg["mount_root"], o.dataset)
    mk = cfg.get("master_key")
    if not mk:
        raise ctl.GrailError("zfs-migrate needs the dataset master key (GRAIL_MASTER_KEY or config)",
                             exit_code=3, reason="missing_credentials")
    work = o.work_dir or tempfile.mkdtemp(prefix="ks-migrate-")
    os.makedirs(work, exist_ok=True)

    es = s3_epoch.EpochStore(ctl._dataset_client(cfg, o.dataset), base_prefix=cfg["prefix"])
    s3_prefix = cfg["prefix"]
    if o.to == "s3_zerofs" and o.target_s3_prefix:
        s3_prefix = o.target_s3_prefix.strip("/")
    store = pitr_lib.PitrStore(pitr_lib.MeteredS3(ctl._dataset_client(cfg, o.dataset)), s3_prefix, o.dataset,
                               mk, "ks-migration-tool", es if o.to == "zfs" else None)
    s3 = S3PitrAdapter(store, pitr_lib, os.path.join(work, "s3"))
    runner = SubprocessRunner(["sudo", "-n"] if (o.sudo or zfs_cfg.get("use_sudo")) else [])
    z = ZfsCommandAdapter(runner, zfs_ds, zfs_mnt)
    bind = mv.OwnerBinding(es, o.dataset)
    rec = bind.read()
    bound = mv.OwnerBinding.backend_of(rec)
    src, dst = (s3, z) if o.to == "zfs" else (z, s3)
    out: Dict[str, Any] = {"ok": True, "dataset": o.dataset, "direction": f"{src.name}->{dst.name}",
                           "bound_backend": bound, "owner": rec.get("owner"), "epoch": rec.get("epoch"),
                           "zfs_dataset": zfs_ds, "dry_run": not o.execute}
    if bound != src.name:
        out.update(ok=False, reason="source_not_bound",
                   error=f"dataset is bound to '{bound}', cannot migrate to '{o.to}'")
        print(json.dumps(out, indent=2))
        return 4
    try:
        out["source_history_points"] = len(src.history())
    except Exception as e:  # history may be absent on a fresh target
        out["source_history_points"] = None
        out["source_history_error"] = str(e)[:200]
    if not o.execute:
        out["plan"] = ["fence source via owner record (owner ks-migration:<id>)", "seed target with history points",
                       "sync live view", "verify content and SQLite integrity", "cutover: bind target backend"]
        out["note"] = "dry-run: nothing was written; re-run with --execute"
        print(json.dumps(out, indent=2))
        return 0
    if not o.source_quiesced:
        raise ctl.GrailError("zfs-migrate --execute requires --source-quiesced: stop the source writer first",
                             exit_code=2, reason="source_not_quiesced")
    if o.to == "zfs":
        _lib = lib
        _st = _lib.read_json_safe(ctl._state_path(cfg, o.dataset)) if hasattr(ctl, "_state_path") else None
        if _st and _st.get("status") not in ("unmounted", "idle_unmounted", "budget_stopped"):
            raise ctl.GrailError(f"S3/ZeroFS source '{o.dataset}' is still mounted on this host (status {_st.get('status')}); "
                                 "unmount it before migrating", exit_code=4, reason="writer_active")
    if not o.live_src:
        raise ctl.GrailError("zfs-migrate --execute needs --live-src (quiesced live view of the source)",
                             exit_code=2, reason="invalid_args")
    if o.to == "s3_zerofs" and not o.target_live:
        raise ctl.GrailError("zfs-migrate --to s3_zerofs --execute needs --target-live (staging directory)",
                             exit_code=2, reason="invalid_args")
    target_live = o.target_live or zfs_mnt
    from backends.zfs import default_profile_properties
    from backends.base import derive_zfs_raw_key
    enc_cfg = zfs_cfg.get("encryption") if isinstance(zfs_cfg.get("encryption"), dict) else {}
    enc_enabled = bool(enc_cfg.get("enabled", True))
    if o.to == "zfs":
        source_encrypted = True  # S3/ZeroFS PITR data is encrypted with the dataset master key
    else:
        rc, val, _ = runner.run(["zfs", "get", "-Hp", "-o", "value", "encryption", zfs_ds])
        source_encrypted = rc == 0 and val.strip() not in ("off", "-", "")
    target_encrypted = True if o.to == "s3_zerofs" else enc_enabled
    out["source_encrypted"] = source_encrypted
    out["target_encrypted"] = target_encrypted
    if source_encrypted and not target_encrypted and not o.allow_plaintext_target:
        out.update(ok=False, reason="plaintext_target_refused",
                   error="source is encrypted; refusing to migrate into an unencrypted target "
                         "(enable zfs.encryption or pass --allow-plaintext-target)")
        print(json.dumps(out, indent=2))
        return 4
    if o.to == "zfs":
        rc, _, _ = runner.run(["zfs", "list", "-H", "-o", "name", zfs_ds])
        if rc != 0:
            props = {"snapdir": "visible"}
            props.update({k: str(v) for k, v in (zfs_cfg.get("dataset_defaults") or default_profile_properties()).items()
                          if k not in ("encryption", "keyformat", "keylocation", "canmount", "mountpoint")})
            raw_key = None
            if enc_enabled:
                raw_key = derive_zfs_raw_key(str(mk).encode("utf-8"), o.dataset, kdf=str(enc_cfg.get("kdf", "scrypt-v1")))
            z.create(props, raw_key=raw_key)
        if enc_enabled:
            rc, ks, _ = runner.run(["zfs", "get", "-Hp", "-o", "value", "keystatus", zfs_ds])
            if ks.strip() == "unavailable":
                raw_key = derive_zfs_raw_key(str(mk).encode("utf-8"), o.dataset, kdf=str(enc_cfg.get("kdf", "scrypt-v1")))
                runner.run(["zfs", "load-key", zfs_ds], raw_key)
            runner.run(["zfs", "mount", zfs_ds])
    else:
        # ZFS source must not be mounted writable while it is copied.
        rc, val, _ = runner.run(["zfs", "get", "-Hp", "-o", "value", "mounted,readonly", zfs_ds])
        vals = val.split()
        if rc == 0 and len(vals) >= 2 and vals[0] == "yes" and vals[1] == "off":
            out.update(ok=False, reason="source_not_quiesced",
                       error=f"ZFS source {zfs_ds} is mounted writable; unmount it or set readonly=on first")
            print(json.dumps(out, indent=2))
            return 4
    live_src = o.live_src if o.to == "zfs" else (o.live_src or zfs_mnt)
    m = mv.Migrator(o.dataset, src, dst, bind, live_src, target_live, os.path.join(work, "w"),
                    os.path.join(work, "journal.json"), pitr_lib, migration_id="cli")
    st = m.run(o.target_owner)
    rec2 = bind.read()
    out.update(phase=st["phase"], points=len(st.get("snapshot_map") or []), verification=st.get("verification"),
               warnings=st.get("warnings"), owner_after={k: rec2.get(k) for k in ("owner", "epoch", mv.BINDING_FIELD)},
               work_dir=work)
    out["ok"] = st["phase"] == mv.CUTOVER
    print(json.dumps(out, indent=2, default=str))
    return 0 if out["ok"] else 1
