# Keelstate native OpenZFS backend

The native OpenZFS backend stores datasets directly in ZFS instead of S3/ZeroFS. It is opt-in with
`--backend zfs` (or `"backend": "zfs"` in the config). The default S3/ZeroFS backend is unchanged.
Target: Linux with OpenZFS 2.4.5 or newer.

Run the commands from a clone of the repository (`bin/grailctl ...`) or after
`scripts/install-keelstate.sh`, which installs the ZFS backend modules as well. `grailctl --help`
lists the ZFS commands; `grailctl <command> --help` shows the options of each one.

## Status

| Mode | Status |
|---|---|
| Single node (one host owns and writes the datasets of a pool) | Supported |
| Multi-host (shared witness, planned handover, operator-confirmed takeover) | **Experimental** |

In multi-host mode a shared CAS witness (a file on shared storage, or an S3 object) records the
current owner, epoch and lease. Every read-write activation checks that the pool GUID and parent
dataset are bound to the requesting host. Unplanned takeover is never automatic: it needs a fence
hook or explicit operator confirmation.

## Configuration

```json
{
  "backend": "zfs",
  "mount_root": "/srv/keelstate",
  "zfs": {
    "pool": "tank",
    "parent_dataset": "bots",
    "use_sudo": true,
    "encryption": {"enabled": true}
  }
}
```

- `zfs.pool` and `zfs.parent_dataset` select where datasets live: `<pool>/<parent_dataset>/<dataset>`.
- `zfs.use_sudo` runs `zfs` through `sudo -n`.
- Encryption is **on by default** (`zfs.encryption.enabled` defaults to `true`, cipher `aes-256-gcm`).
  Every ZFS command that creates or opens a dataset therefore needs the master key in
  `GRAIL_MASTER_KEY` (or `master_key` in the config); without it `promote` fails with
  `Encryption enabled for ZFS dataset ..., but no master_key was provided`. Set
  `"encryption": {"enabled": false}` only for unencrypted test pools. Keys are loaded only while
  the dataset is mounted and unloaded on unmount.
- New datasets get the default property profile (`default`: compression `lz4`, `atime=off`,
  `recordsize=128K`, `xattr=sa`, ...). The space-saving profile `space_saving` uses `zstd-1`
  (`grailctl zfs-profile apply --profile-id space_saving --target-dataset <ds>`).
  Measured trade-off (ARC tuner, A/A noise below 1%): `zstd-1` vs `lz4` saves 17.5% space but loses
  about 68% cached read throughput; the earlier property study measured writes only. `lz4` is the
  default for workspace data; use `zstd-1` for space-first or archive data. `zfs.dataset_defaults` overrides individual properties.
  Dedup stays `off` until measured (see the dedup advisor).

## Single-node lifecycle

```bash
grailctl preflight        --backend zfs --dataset bot-alpha
grailctl promote          --backend zfs --dataset bot-alpha
grailctl flush            --backend zfs --dataset bot-alpha
grailctl history snapshot --backend zfs --dataset bot-alpha --tier hot --source <mountpoint>
grailctl history list     --backend zfs --dataset bot-alpha
grailctl history restore  --backend zfs --dataset bot-alpha --at <snapshot> --to <new-dir>
# In-place restore (experimental): replaces the live dataset
KEELSTATE_EXPERIMENTAL_PROMOTE=1 grailctl history restore --backend zfs --dataset bot-alpha \
  --at <snapshot> --promote --experimental-promote
grailctl unmount          --backend zfs --dataset bot-alpha
```

`history snapshot` requires `--source` (the dataset mountpoint) and the writer's epoch: it uses the
epoch recorded on the dataset at promote, or `--expected-epoch`.

`history restore` needs a destination: `--to <new-dir>` restores a copy into a new directory and
leaves the live dataset unchanged. Without `--to` or `--promote` it fails with
`restore requires to_dir`. In-place restore (`--promote`) is disabled unless `--experimental-promote`
and `KEELSTATE_EXPERIMENTAL_PROMOTE=1` are both given.

In-place restore keeps the previous live dataset as `<dataset>-prerestore-*`. If a restore is
interrupted after that rename, the next promote restores the saved copy instead of creating an empty
dataset; if several saved copies exist it refuses and asks for manual recovery. On a pool enrolled in
witness mode, in-place restore with promote is refused.

## Replication

```bash
# The parent of the destination dataset must exist on the receiving pool (e.g. `zfs create tank2/bots`).
# One incremental (raw, for encrypted datasets) send to a peer pool, local or over SSH
grailctl replicate --backend zfs --dataset bot-alpha \
  --dst-dataset tank2/bots/bot-alpha --peer-id node-b [--ssh-target user@node-b]

# Periodic replication loop (RPO is about --interval-secs)
grailctl repl-daemon --backend zfs --dataset bot-alpha \
  --dst-dataset tank2/bots/bot-alpha --peer-id node-b [--ssh-target user@node-b] --interval-secs 30
```

Replication carries the source `dedup` and `compression` properties to the receiver
(`zfs recv -o dedup=... -o compression=...`); a plain receive would drop them. If those properties
cannot be read, replication fails instead of silently dropping them. Receives into a dataset that is
mounted writable are refused.

## Property profiles

```bash
grailctl zfs-profile list
grailctl zfs-profile show  --profile-id default
grailctl zfs-profile show  --profile-id sqlite_child_dataset
grailctl zfs-profile apply --profile-id default --target-dataset tank/bots/bot-alpha            # dry-run
grailctl zfs-profile apply --profile-id default --target-dataset tank/bots/bot-alpha --execute
```

## Health check: zfs-doctor

Read-only. Checks pool health and capacity, replication lag, unfinished receives, holds, key
availability, ARC and memory pressure, and differences from the default profile.

```bash
grailctl zfs-doctor [--pool tank] [--dataset tank/bots/bot-alpha] [--sudo] [--pretty]
grailctl zfs-doctor --ssh user@node-b --sudo
```

Exit codes: 0 healthy, 1 warnings, 2 usage error, 3 critical, 4 incomplete.

## Dedup advisor: zfs-dedup-advisor

Advisory only; it never changes datasets.

```bash
grailctl zfs-dedup-advisor /path/to/bot-alpha [--recordsize 128K] [--host-ram 16G]
grailctl zfs-dedup-advisor reflink /path/to/bot-alpha --advisor-json advisor.json            # dry-run
grailctl zfs-dedup-advisor reflink /path/to/bot-alpha --advisor-json advisor.json --execute
```

The recommendation follows the vendored dedup rules (schema 3.0). The `reflink` subcommand shares
extents of identical files and is a dry run unless `--execute` is given.

## Mixed S3/ZFS fleets

One config can mix backends: a dataset entry may set its own `"backend"` and a `"zfs"` section
that overrides the top-level `zfs` section.

```json
{
  "mount_root": "/srv/keelstate",
  "zfs": {"pool": "tank", "parent_dataset": "bots", "use_sudo": true},
  "datasets": [
    {"id": "bot-s3"},
    {"id": "bot-zfs", "backend": "zfs"},
    {"id": "bot-zfs2", "backend": "zfs", "zfs": {"parent_dataset": "fleet2"}}
  ]
}
```

Backend precedence: `--backend` > `datasets[].backend` > `GRAIL_BACKEND` > top-level `backend` >
`s3_zerofs`. Commands such as `status`, `promote`, `pitr-check` and the fleet daemon resolve the
backend per dataset, so entries without `backend` behave as before. The daemon does not load S3
credentials when every active dataset uses ZFS.

## Migration: zfs-migrate

Moves one dataset between S3/ZeroFS and native ZFS, in both directions. Dry-run by default.
**Experimental:** `--execute` requires `--experimental`. `--execute` (including `--abort --execute`) is refused unless the backend binding guard is on (`ks_backend_guard: true` or `GRAIL_KS_BACKEND_GUARD=1`).

```bash
# Plan only: reads the owner-record backend binding and the source history, writes nothing
grailctl zfs-migrate --dataset bot-alpha --to zfs [--pool tank]

# Perform the migration (source must be quiesced)
grailctl zfs-migrate --dataset bot-alpha --to zfs --live-src /path/to/live --source-quiesced --experimental --execute
grailctl zfs-migrate --dataset bot-alpha --to s3_zerofs --live-src <zfs mountpoint> \
  --target-live /path/to/staging --source-quiesced --experimental --execute
```

The ZFS pool comes from `--pool` or `zfs.pool` in the config. `zfs-migrate` does not accept
`--config`; it reads the config only from the `GRAIL_CONFIG` environment variable. It also needs the
S3/ZeroFS endpoint and bucket, because the owner record and PITR history live in S3. The migration fences the source through
the owner record, copies history and the live view, verifies content and SQLite integrity, and at
cutover binds the dataset to the target backend (`ks_backend` in the owner record). Clients refuse
promote and snapshot when the owner record binds the dataset to the other backend, and refuse when
the owner record cannot be read.

## Experimental multi-host commands

```bash
# Planned RPO=0 handover of the whole witness group
grailctl handover --backend zfs --dataset bot-alpha --distributed \
  --dst-pool tank2 --dst-parent bots --dst-host node-b ...

# Unplanned takeover: requires --manual-override, --confirm-old-owner-down and the lease instance being taken over
grailctl takeover --backend zfs --dataset bot-alpha --manual-override --confirm-old-owner-down \
  --confirm-owner <owner> --confirm-epoch <epoch> --confirm-lease-id <lease-id>
```

`handover` without distributed witness settings is refused (`legacy_handover_removed`).
`--fence-cmd` is refused for takeover. A frozen holder (SIGSTOP, kernel D-state, paused VM) cannot be
fenced by the userspace watchdog alone; the old owner must actually be stopped.

## Known limitations

- Multi-host mode is experimental.
- A handover that crashes while activating a group cannot resume automatically.
- Recovery of a handover after the `activated` state can finish without a supervised destination
  session (no watchdog).
- The ARC/property tuner is available as `grailctl zfs-tune` (subcommands `probe`, `plan`, `bench`,
  `auto`, `apply`, `rollback`, `verify`, `recover`). It reads the in-repo `lib/backends/props_candidates.json`.
  Changing global ARC settings is opt-in (`--allow-global-arc-change`); `apply` is a dry run unless `--execute`.
  Its `pareto_front` is the true non-dominated front over all measured candidates, including trade-off
  points; `accepted_front` is the separate acceptance filter (no throughput regression beyond the budget,
  at least 3% space saved).

### Backend binding guard (opt-in)

The `ks_backend` binding guard (promote, history snapshot, `bot-ws` mount/handover) and the
`epoch_required` refusal for snapshots without a local epoch are off by default, so the default
S3/ZeroFS path behaves as before. Enable them with `ks_backend_guard: true` in the config or
`GRAIL_KS_BACKEND_GUARD=1` when datasets may be migrated between backends.

### Migration limitations

- ZFS to S3 writes the migrated live view to `--target-live` (a staging directory, default under the
  work directory) and loads it into the dataset's ZeroFS volume before cutover, verifying it by
  reopening the volume read-only. `--execute` still requires `--experimental`, `--source-quiesced`
  and the backend binding guard.
- An interrupted migration can leave the owner record fenced (`owner` = `ks-migration:<id>`).
  `grailctl zfs-migrate --dataset <ds> --abort` shows the planned release; add `--execute --source-quiesced`
  to restore the previous owner. It only acts while the migration is in the pre-cutover `copying` state
  and deletes nothing.
- When returning to an S3 prefix that still holds the dataset's earlier PITR history, the retained
  ring is kept and the migrated points are appended to it. Before an existing ZeroFS volume is
  overwritten, its content is saved to PITR.
- For an S3/ZeroFS source, the command refuses if the dataset is still mounted on this host. It cannot
  see mounts on other hosts; `--source-quiesced` is the operator's confirmation that no writer is active.
