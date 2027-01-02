# Fleet mode: replication, standby takeover and failback

Fleet mode is how Keelstate runs in production. Agents keep writing to their ordinary local folders. A sync daemon copies changed datasets into each dataset's ZeroFS volume on object storage, flushes, and unmounts volumes that stay idle. A standby host can take one or more datasets over, and the primary can later pull the standby's changes back without overwriting live folders.

The tools live in [`fleet/`](https://github.com/xgluko/keelstate/tree/main/fleet/). They call the `keelstate` CLI and never print secret values.

## Tools

| Tool | Runs on | Purpose |
|---|---|---|
| `fleet/keelstate-sync-daemon.sh` | primary | Starts, stops, supervises and checks the sync daemon (`start`, `stop`, `restart`, `ensure-running`, `status`, `resume <dataset> [--confirm-merged]`). A supervisor restarts the daemon if it exits. |
| `fleet/keelstate-watch-sync.py` | primary | Change-triggered sync loop: fingerprints local sources, debounces changes, mounts at most `--max-hot-mounts` volumes, unmounts idle ones, enforces request budgets, and pauses a dataset if another host took ownership or its epoch moved. |
| `fleet/keelstate-migrate.py` | primary | Copies sources into a mounted dataset (`export`), verifies the replica (`verify`), and rolls back the last delta (`rollback`). Copies SQLite databases with the online backup API and excludes whole files that look like credentials. Never modifies source files. |
| `fleet/keelstate-standby.sh` | standby | `status`, `takeover`, `verify`, `release` and `failback` for one dataset, a list, or `all`. Takeover verifies the replica against its receipt. |
| `fleet/keelstate-failover.sh` | primary | `promote`, `failback`, `status`, and `pull-back`: stages the standby's copy into a separate timestamped directory. Pull-back never overwrites live folders. |
| `fleet/keelstate-merge-back.py` | primary | Three-way merge of a staged pull-back into the live folders. Dry-run by default; changes live files only with `--apply`. |
| `fleet/keelstate-roster-sync.py` | primary | Optional: onboards new agent folders and retires missing ones in the manifest (dry-run by default). Can copy the manifest to standbys over SSH. |
| `fleet/keelstate-healthcheck.sh` | primary | Watchdog with no object-storage requests: alerts on a dead daemon, stale heartbeat, paused or stale datasets, corrupt ledger, budget limits, and stale external liveness. Exit 0 means healthy. |
| `fleet/keelstate-budget-reconcile.py` | primary | Compares local usage ledgers with Cloudflare account-wide R2 usage (GraphQL, needs `CF_API_TOKEN` and an account id) or with totals passed on the command line. |
| `fleet/keelstate-primary-watch.sh` | standby | Read-only liveness check of the primary over Tailscale. Alert only: it never takes over automatically. |

## Configuration

All paths have defaults under the user's XDG directories and can be overridden:

| Variable | Default | Meaning |
|---|---|---|
| `KEELSTATE_CONFIG` | `~/.config/keelstate/config.json` | `keelstate` config for this host |
| `KEELSTATE_MANIFEST` | `~/.config/keelstate/manifest.json` | Dataset manifest: sources and SQLite databases per dataset |
| `KEELSTATE_STATE_DIR` | `~/.local/state/keelstate` | Daemon state, logs, locks, health files |
| `KEELSTATE_IMPORT_DIR` | `$KEELSTATE_STATE_DIR/standby-imports` | Where pull-back stages standby copies |
| `KEELSTATE_CTL` | `bin/keelstate` in this checkout, else `keelstate` on `PATH` | Coordinator CLI |
| `KEELSTATE_TARGET_ROOT` | `mount_root` from the config | Mount root |
| `KEELSTATE_AGENTS_DIR` | unset | Optional directory of per-agent folders for roster sync and the health check |

Credentials come from the environment: `GRAIL_BUNDLE`, or `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and the dataset password (`ZEROFS_PASSWORD` or `GRAIL_MASTER_KEY`). The environment variable prefix `GRAIL_` is kept from the development codename.

Daemon timing can be tuned with `KEELSTATE_DEBOUNCE_SECS`, `KEELSTATE_MIN_SYNC_INTERVAL_SECS`, `KEELSTATE_MAX_DIRTY_AGE_SECS`, `KEELSTATE_IDLE_UNMOUNT_SECS` and `KEELSTATE_MAX_HOT_MOUNTS`. Extra flags, such as priority datasets, can be added in `~/.config/keelstate/daemon-flags.sh`:

```bash
DAEMON_EXTRA+=(--priority-dataset agent-a)
```

For priority datasets the daemon asks `keelstate cadence --priority` for the sync interval (30 s by default, stretched by the budget guard). If cadence exits 7, priority datasets wait until it admits them again. If cadence is unavailable, the daemon uses 90 s. Add `--priority-interval-secs N` to fix the interval.

## Quick start: primary

```bash
scripts/install-keelstate.sh
mkdir -p ~/.config/keelstate
cp examples/fleet-primary-config.json ~/.config/keelstate/config.json   # edit endpoint, bucket, mount_root
cp examples/fleet-manifest.json ~/.config/keelstate/manifest.json       # edit sources for your agents

export GRAIL_R2_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export GRAIL_R2_BUCKET="<BUCKET>"
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY>"
export ZEROFS_PASSWORD="<DATASET_ENCRYPTION_PASSWORD>"

# One sync pass, then start the supervised daemon
python3 fleet/keelstate-watch-sync.py --mode once
fleet/keelstate-sync-daemon.sh start
fleet/keelstate-sync-daemon.sh status
fleet/keelstate-healthcheck.sh
```

The mount root must exist and be writable, or be creatable by your user. `mount_root` in the examples is `/mnt/keelstate`.

## Onboarding with roster sync

Run `fleet/keelstate-roster-sync.py --agents-dir DIR` to preview changes. Add
`--apply` to back up and update the primary config, promote each uninitialized PITR
dataset with `--expect-epoch 0`, and verify local ownership and mount health
before publishing the manifest. Each new dataset is unmounted after its seed so that batches larger than the mount limit can finish. Add `--seed-new` to copy data before publication. A failed seed
or promotion leaves the live manifest unchanged. Fix the reported issue and
rerun with the same options to resume from the adjacent `.pending.json` file.
The journal records each dataset's owner and epoch. A retry stops if either changed,
and remounts only with the recorded epoch (`promote --expect-epoch`).
Backups go in a `backups` directory beside each file unless you set `--backup-dir`.

For a custom manifest, pass `--config` and, if roster sync should manage the
daemon, `--daemon-ctl`. To include a work folder, set `--workspace-root DIR`
and repeat `--work-dir BOT_UUID=ABSOLUTE_PATH` for folders below it. Each
folder maps to `work/<folder-name>` and must avoid global exclusions.

`--sync-standbys --standby HOST:REMOTE_PATH` copies only the published
manifest. If a standby config lists datasets, add an id-only entry
`"<dataset_id>": {"id": "<dataset_id>"}` under `datasets` for each new one.

## Quick start: standby

Use the same bucket and prefix, with a different `host_id` (see `examples/fleet-standby-config.json`), and the same manifest.

```bash
fleet/keelstate-standby.sh status all
fleet/keelstate-standby.sh takeover agent-a --planned --full-verify
# ... run the agent on the standby against the restored copy ...
fleet/keelstate-standby.sh failback agent-a
```

`--planned` refuses the takeover if the epoch changed since the status check. Without it, takeover is unconditional and fences the current owner.

## Failback on the primary

```bash
fleet/keelstate-sync-daemon.sh stop          # or make sure the dataset is paused
fleet/keelstate-failover.sh pull-back --config ~/.config/keelstate/config.json --dataset agent-a
fleet/keelstate-merge-back.py --dataset agent-a --stage-dir <stage_dir printed by pull-back>
# review the dry run, then apply:
fleet/keelstate-merge-back.py --dataset agent-a --stage-dir <stage_dir> --apply
fleet/keelstate-sync-daemon.sh start
fleet/keelstate-sync-daemon.sh resume agent-a --confirm-merged
```

`resume` refuses while a staged pull-back has not been acknowledged, unless `--confirm-merged` is given.

## On-disk metadata names

Replicas keep metadata files named `.grail-current.json`, `.grail-receipt.json`, `.grail-excluded-paths.json` and a `.grail-rollback/` directory. These names come from the development codename and are kept so existing replicas stay readable.

## Limits

- Replication lag is the recovery point: changes since the last sync are lost if the primary disappears. With the default cadence this is usually up to about 5 minutes.
- Failover is operator-initiated. The primary watcher only alerts.
- Merge-back keeps one rollback generation.
- Stop the agent on the old host before starting it on the standby. Storage fencing stops stale writes from being published, but it does not stop processes.

## Health check notes

`keelstate-healthcheck.sh` treats the Cloudflare budget reconciliation file and the external liveness file as optional. If you use them, set `KEELSTATE_REQUIRE_CF_RECONCILE=1` or `KEELSTATE_REQUIRE_EXTERNAL_LIVENESS=1` so a missing file raises an alert. A stale or failed file always raises an alert.
