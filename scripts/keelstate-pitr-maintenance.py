#!/usr/bin/env python3
"""
Daily PITR maintenance helper (per pitr/INTEGRATION.md §3.3):
- Runs GFS retention prune (--keep-hot 24h --keep-daily 14 --keep-weekly 4 --grace 3600) per dataset.
- On cohort rollover days (deterministic sha256(dataset) % 6 == utc_day % 6, every 30d window),
  optionally triggers a --full snapshot before prune so old generation packs unpin and reclaim.
"""
import argparse
import datetime
import hashlib
import json
import os
import subprocess
import sys

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
GRAILCTL = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "bin", "grailctl"))


def is_full_rollover_day(dataset: str, now_utc: datetime.datetime, cohorts: int = 6) -> bool:
    cohort = int(hashlib.sha256(dataset.encode("utf-8")).hexdigest()[:8], 16) % cohorts
    return (now_utc.day % cohorts) == cohort


def main() -> int:
    p = argparse.ArgumentParser(description="Daily Keelstate PITR prune + staggered cohort full rollover")
    p.add_argument("--config", required=True, help="Grail/Keelstate JSON config")
    p.add_argument("--dataset", action="append", default=[], help="Dataset ID (repeatable; default: all in config)")
    p.add_argument("--source-map", default=None, help="Optional JSON mapping {dataset: local_source_dir} for cohort --full")
    p.add_argument("--keep-hot", default="24h")
    p.add_argument("--keep-daily", type=int, default=14)
    p.add_argument("--keep-weekly", type=int, default=4)
    p.add_argument("--grace", type=float, default=3600.0)
    p.add_argument("--unsafe-grace", action="store_true", help="Allow --grace below 600 s")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    datasets = list(args.dataset)
    if not datasets:
        for entry in cfg.get("datasets") or []:
            dsid = entry.get("id") if isinstance(entry, dict) else str(entry)
            if dsid:
                datasets.append(dsid)

    src_map = {}
    if args.source_map and os.path.exists(args.source_map):
        with open(args.source_map, "r", encoding="utf-8") as f:
            src_map = json.load(f)

    now = datetime.datetime.now(datetime.timezone.utc)
    results = []
    any_err = False
    for dsid in datasets:
        entry = {"dataset": dsid}
        if dsid in src_map and is_full_rollover_day(dsid, now) and not args.dry_run:
            r_full = subprocess.run(
                [GRAILCTL, "history", "snapshot", "--config", args.config, "--dataset", dsid, "--source", src_map[dsid], "--full", "--json"],
                capture_output=True, text=True, timeout=180,
            )
            entry["cohort_full_rc"] = r_full.returncode
            if r_full.returncode != 0:
                any_err = True
                entry["cohort_full_err"] = r_full.stderr.strip()[:300]

        cmd = [
            GRAILCTL, "history", "prune", "--config", args.config, "--dataset", dsid,
            "--keep-hot", args.keep_hot, "--keep-daily", str(args.keep_daily),
            "--keep-weekly", str(args.keep_weekly), "--grace", str(args.grace), "--json",
        ] + (["--unsafe-grace"] if args.unsafe_grace else []) + [
        ]
        if args.dry_run:
            cmd.append("--dry-run")
        r_pr = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        entry["prune_rc"] = r_pr.returncode
        try:
            entry["prune"] = json.loads(r_pr.stdout)
        except Exception:
            entry["prune_raw"] = r_pr.stdout[:300]
        if r_pr.returncode != 0:
            any_err = True
        results.append(entry)

    print(json.dumps({"ok": not any_err, "utc_date": now.strftime("%Y-%m-%d"), "results": results}, indent=2))
    return 1 if any_err else 0


if __name__ == "__main__":
    sys.exit(main())
