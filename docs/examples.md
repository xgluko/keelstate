# Examples & Upgrade Guide

The commands below use `keelstate` (also available as `grailctl`) with stock ZeroFS 2.3.7. They were verified on Linux x86-64. The sections marked for 0.1.3 describe unreleased changes on `main`.

## 1. Two-host takeover and failback

On **host-a** (initial owner):

```bash
export GRAIL_R2_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export GRAIL_R2_BUCKET="<BUCKET>"
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY>"
export ZEROFS_PASSWORD="<DATASET_ENCRYPTION_PASSWORD>"

cat > host-a.json <<'JSON'
{"schema_version": 1, "host_id": "host-a", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config host-a.json --dataset my-agent --json
keelstate promote   --config host-a.json --dataset my-agent --json
# Write state under the returned data_path, then flush before planned handover:
keelstate flush     --config host-a.json --dataset my-agent --json
keelstate unmount   --config host-a.json --dataset my-agent --json
```

On **host-b** (standby taking over — running `preflight` ahead of time warms the local `0600` tmpfs password-session proof so standby failover avoids repeating PBKDF2-600k):

```bash
cat > host-b.json <<'JSON'
{"schema_version": 1, "host_id": "host-b", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config host-b.json --dataset my-agent --json
keelstate promote   --config host-b.json --dataset my-agent --json
keelstate status    --config host-b.json --dataset my-agent --json
```

To fail back to **host-a**, flush and unmount on **host-b**, then run `keelstate promote --config host-a.json --dataset my-agent --json` on **host-a**.

## 2. Experimental PITR (enable, snapshot, history, restore)

Point-in-Time Recovery (PITR) is **experimental, off by default, and restore-to-path only**. Datasets that leave PITR disabled incur **zero** extra S3 requests.

Requirements for PITR: Python package `cryptography>=51.0.1` installed and a 32-byte base64url `GRAIL_MASTER_KEY` (store it safely outside the bucket — without it, snapshots cannot be decrypted).

```bash
export GRAIL_MASTER_KEY="$(python3 -c 'import os, base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')"

cat > keelstate-pitr.json <<'JSON'
{
  "schema_version": 1,
  "host_id": "host-a",
  "r2": {"prefix": "keelstate/v1", "region": "auto"},
  "datasets": [
    {
      "id": "my-agent",
      "pitr_enabled": true
    }
  ]
}
JSON
```

Set the JSON boolean `pitr_enabled` on each dataset. A dataset-level `pitr` key, or a top-level `pitr` or `pitr_enabled` key, is ignored and causes a warning on stderr; it does not enable PITR.

Promote, write state, take an encrypted CoW snapshot, inspect history, and restore to a **new** directory path:

```bash
# 1. Promote and capture data_path
DATA_PATH=$(keelstate promote --config keelstate-pitr.json --dataset my-agent --json   | python3 -c 'import json, sys; print(json.load(sys.stdin)["data_path"])')

# 2. Write state and flush to S3
echo "v1-agent-memory" > "$DATA_PATH/state.txt"
keelstate flush --config keelstate-pitr.json --dataset my-agent --json

# 3. Take an encrypted PITR snapshot (returns uberblock.txg, e.g. 1)
keelstate history snapshot --config keelstate-pitr.json --dataset my-agent --source "$DATA_PATH" --json

# 4. List recorded Uberblocks and run read-only ring health check
keelstate history list --config keelstate-pitr.json --dataset my-agent --json
keelstate pitr-check --config keelstate-pitr.json --dataset my-agent --confirm 1 --interval 0 --json

# 5. Restore snapshot txg:1 to a new (non-existent) target directory
keelstate history restore   --config keelstate-pitr.json   --dataset my-agent   --at txg:1   --to /tmp/my-agent-restored   --json

cat /tmp/my-agent-restored/state.txt
# v1-agent-memory
```

You can also pass an ISO-8601 UTC timestamp to `--at` (for example `--at 2027-01-01T17:15:45Z`) or add `--verify-only` / `--dry-run` to validate a snapshot before restoring. Preview retention with `--dry-run`, then run the prune command again without it to remove expired snapshots and reclaim unreferenced packs:

```bash
keelstate history prune --config keelstate-pitr.json --dataset my-agent --dry-run --json
keelstate history prune --config keelstate-pitr.json --dataset my-agent --json
```

### PITR behavior for 0.1.3

These changes are available on `main` and planned for 0.1.3. They are automatic and add no PITR configuration keys. The storage format and encryption are unchanged: both versions can read snapshots written by the other. PITR remains experimental and off by default.

**Snapshots.** `keelstate history snapshot --source <dir>` compresses new chunks concurrently (up to four workers) when there are at least 2 MiB of new chunks, and reads small files concurrently from Linux FUSE sources with many files. Add `--full` to start a new generation base pack.

If Keelstate cannot inspect or read a source file, the snapshot exits with code `6` and does not publish a new snapshot. Resource errors during SQLite detection (`EMFILE`, `ENFILE`, `ENOMEM`) cause a serial retry; if detection still fails, the snapshot stops instead of storing a SQLite database as a plain file. Databases recognized by their contents are stored as consistent SQLite backups, without their `-wal` and `-shm` sidecars.

**Restore and verification.**

```bash
keelstate history list --config keelstate-pitr.json --dataset my-agent --verify --json
keelstate history restore --config keelstate-pitr.json --dataset my-agent --at txg:1 --verify-only --json
keelstate history restore --config keelstate-pitr.json --dataset my-agent --at txg:1 --to /tmp/my-agent-restored-2 --json
```

`--verify-only` checks the snapshot without creating a destination. Verification and restore reuse the downloaded pack that contains the manifest and reuse authenticated duplicate chunks within the same operation. Large data is decoded with up to four workers. On a local destination, restored files can be synchronized concurrently; every file is synchronized before the new directory is published. FUSE destinations synchronize sequentially. If the destination already exists, the default restore leaves it unchanged and exits with code `6`.

**Retention and pruning.**

```bash
keelstate history prune --config keelstate-pitr.json --dataset my-agent \
  --keep-hot 24h --keep-daily 14 --keep-weekly 4 --at txg:1 --dry-run --json
```

| Option | Default | Meaning |
|---|---|---|
| `--keep-hot DURATION` | `24h` | Keep every snapshot newer than this duration |
| `--keep-daily N` | `14` | Keep the newest snapshot of each of this many UTC days that contain snapshots |
| `--keep-weekly N` | `4` | Keep the newest snapshot of each of this many ISO weeks that contain snapshots |
| `--at SELECTOR` | unset | Also keep this pinned snapshot |
| `--grace SECONDS` | `3600` | Minimum age before an unreferenced pack can be deleted; at least 600 by default |
| `--unsafe-grace` | off | Allow a grace period below 600 seconds; use only when no writer can be running |
| `--dry-run` | off | Report `retained_txgs` and `pruned_txgs` without changing history |
| `--expected-epoch N` | current epoch | Require the specified writer epoch; a mismatch exits with code `4` |

The newest snapshot is always kept. Unlike `sweep-orphans`, `history prune` **changes history unless `--dry-run` is given**. A prune dry run previews retention only; it does not list the packs that garbage collection would delete.

During an actual prune, Keelstate verifies the retained snapshots before removing expired entries from the history. It later reuses those verified manifests only if a fresh listing shows the same pack with the same strong ETag. If a pack is missing or its ETag is missing, weak or changed, Keelstate reads it again and stops if it cannot verify the retained snapshot. Packs referenced by retained snapshots, packs within the grace period and pending packs are not deleted. Run `history prune` again later to delete packs reported in `skipped_grace_packs`.

Run snapshots and pruning on the host that currently owns the dataset. See [Troubleshooting](troubleshooting.md) for errors. To delete unreferenced ZeroFS segments, which is separate from PITR pruning, see [Orphan segment sweeper](orphan-sweeper.md).

## Upgrading from `v0.1.3` to the upcoming 0.1.4

1. Stop workloads and the fleet sync daemon, then flush and unmount all volumes on every host, using the commands in the next section.
2. Install the current version. Existing configuration files need no changes: without a backend setting, Keelstate continues to use S3/ZeroFS, and the backend binding guard remains off by default.
3. Run `keelstate preflight` and promote each dataset on the host that should own it.
4. For datasets with PITR, run `keelstate history list --verify --config keelstate.json --dataset <DATASET> --json`. Optionally restore a snapshot with `--at txg:<N> --verify-only`.

The storage format is unchanged. Tested on local S3 with stock ZeroFS 2.3.7, with and without PITR:
both versions read, verify and restore the other version's S3 snapshots, including SQLite databases,
and both can continue writing after switching. Existing CLI options and their defaults remain available;
the new `--backend` option defaults to the configured backend or S3/ZeroFS.

To roll S3-only datasets back to `v0.1.3`, stop workloads, flush and unmount, reinstall `v0.1.3`, and
promote the datasets. Before rolling back:

- Resolve any pending operator resume as described in [Troubleshooting](troubleshooting.md#rollback-to-v013-from-a-later-version).
- `v0.1.3` has no native ZFS backend and silently ignores `backend` and `zfs` configuration settings. Before rolling back, migrate every native ZFS dataset back to S3 with the current version, and do not roll back while a migration is in progress. Remove `--backend` from scripts: `v0.1.3` rejects that option.
- `v0.1.3` does not create the quarantine copies that the current `sweep-orphans --apply` keeps under `<prefix>_grail_meta/<dataset>/orphan-quarantine/` before deleting orphan segments. Review that directory with the current version before rolling back, and use a maintenance window for orphan sweeping.

## Compatibility between 0.1.3 development builds and `v0.1.2`

Stop workloads, then flush and unmount all volumes on every host before switching versions:

```bash
keelstate flush   --config keelstate.json --dataset <DATASET> --json
keelstate unmount --config keelstate.json --dataset <DATASET> --json
```

After switching, run `keelstate preflight` and `keelstate promote` on the host that should own each dataset. Both versions use stock ZeroFS 2.3.7 and the same storage format, with or without PITR.

The defaults change on upgrade: `reconcile --autostart` starts independent datasets concurrently. Pass `--parallel 1` to keep the sequential behavior of `v0.1.2`, which does not support `--parallel`. Remove `--parallel` and any `status --fail-on-remote-error` option from scripts before rolling back to `v0.1.2`, and do not run `sweep-orphans` there. For an upgrade from `v0.1.1`, first review the notes below.

## 3. Upgrading from `v0.1.1` to `v0.1.2`


1. **Flush and unmount all volumes on every host before upgrading** (mandatory, especially in experimental lease mode `fencing_poll_secs > 0`, so no `v0.1.1` writer or watchdog remains active):
   ```bash
   keelstate flush   --config keelstate.json --dataset <DATASET> --json
   keelstate unmount --config keelstate.json --dataset <DATASET> --json
   ```
2. **Install `v0.1.2`** (ships stock ZeroFS 2.3.7 only; ZeroFS C7 is deferred to `0.1.3`):
   ```bash
   git fetch --tags && git checkout v0.1.2
   scripts/install-keelstate.sh
   ```
3. **Promote on the active host:**
   ```bash
   keelstate preflight --config keelstate.json --dataset <DATASET> --json
   keelstate promote   --config keelstate.json --dataset <DATASET> --json
   ```
   - On the first `v0.1.2` takeover of a `v0.1.1` dataset, `promote` upgrades the `owner.json` password verifier from legacy HMAC to PBKDF2-HMAC-SHA256 (600,000 iterations, SEC-03) and performs a one-time `GET ring.json` probe to cache `pitr_ring` participation (subsequent `v0.1.2+` handovers incur zero extra S3 requests when PITR is off).
   - **Legacy PITR datasets:** For each dataset that used PITR on `v0.1.1`, run a one-time `keelstate promote` with `"pitr_enabled": true` for that dataset after upgrading so its `pitr_ring` coordination marker is published in `owner.json`.

## 4. Rolling back from `v0.1.2` to `v0.1.1`

> **Do not roll PITR datasets back to `v0.1.1`.** `v0.1.1` does not implement `R-01..R-04` ring fencing or `pitr_ring` handover coordination.

For **non-PITR** datasets only:

1. **Stop active workloads, flush, and unmount** on every host.
2. **Merge usage journals on every host while still on `v0.1.2`:**
   ```bash
   keelstate usage --config keelstate.json --json
   ```
   `v0.1.1` does not read the separate `r2_usage.spill.jsonl` journals introduced in `v0.1.2`; running `usage` (or `status`) merges pending counts into `r2_usage.json` before downgrading.
3. **Reinstall `v0.1.1`** and run `keelstate promote`.
4. **Security caveat (SEC-03):** Promoting a dataset on `v0.1.1` overwrites `owner.json` with the weaker legacy v1 HMAC password verifier. Re-upgrading to `v0.1.2` and promoting restores PBKDF2-600k.
