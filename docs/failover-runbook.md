# Failover runbook

This runbook describes failover with `keelstate` alone. Commands print JSON when given `--json`. Never print credentials.

## Before you start

- Every host has the same bucket, prefix and dataset password, and a unique `host_id` in its config.
- Standby hosts use the `default` sync profile.
- Know which mode the dataset uses:
  - **Replication mode:** agents write to local folders on the primary; the dataset in the bucket is a copy.
  - **Direct-mount mode:** agents write to the mounted volume.

## Check status

```bash
keelstate status --config keelstate.json --dataset <dataset> --json
```

Look at `r2_owner`, `r2_epoch`, `mounted` and `fenced`.

## Planned failover (primary reachable)

1. On the primary, stop the agent that uses `<dataset>` so it does not keep writing.
2. On the primary, flush and unmount:
   ```bash
   keelstate flush   --config keelstate.json --dataset <dataset> --json
   keelstate unmount --config keelstate.json --dataset <dataset> --json
   ```
3. On the standby, take over with the expected epoch (the epoch you saw in `status`):
   ```bash
   keelstate promote --config standby.json --dataset <dataset> --profile default --expect-epoch <epoch> --json
   ```
4. Verify the data: compare file checksums with the receipt written by the replication daemon, and run `PRAGMA integrity_check` on every SQLite database.
5. Start the agent on the standby, pointing it at the reported `data_path` (direct-mount mode) or at a restored copy of it (replication mode).

Reference measurement: takeover of a shared dataset on a standby host took 18.6 s including full verification of 2,143 files and 1 SQLite database; the volume was ready after 6.3 s.

## Emergency failover (primary unreachable)

1. Make sure the primary is really down or isolated. Fencing stops the old host from publishing writes, but it does not stop the agent process on the old host.
2. On the standby:
   ```bash
   keelstate promote --config standby.json --dataset <dataset> --profile default --json
   ```
3. Verify as above. In replication mode, changes made on the primary after its last successful sync (usually up to a few minutes) are not in the replica.
4. If the old primary comes back, its next `flush` is rejected (`rc=4`, or `rc=6` if its ZeroFS process was already stopped). Its replication daemon pauses that dataset instead of overwriting the standby's data.

## Failback

1. On the standby, stop the agent, then flush and unmount cleanly:
   ```bash
   keelstate flush   --config standby.json --dataset <dataset> --json
   keelstate unmount --config standby.json --dataset <dataset> --json
   ```
   If unmount reports `unmount_flush_failed`, ZeroFS stays running so unflushed data is preserved. Restore storage connectivity and retry `keelstate unmount`. Do not kill ZeroFS or force-unmount FUSE, or data can be lost.
2. On the primary, take the dataset back:
   ```bash
   keelstate promote --config keelstate.json --dataset <dataset> --json
   ```
3. In replication mode, copy the standby's changes into a separate staging directory first, review the diff against the live local folders, and only then merge. Never let the replication daemon resume before this review, or it may overwrite the standby's changes with older local files.
4. Resume replication for the dataset.

Reference measurement: failback took 3.9 s, plus 11.3 s to pull the copy back to the primary.

## After a host restart or replacement

```bash
keelstate reconcile --config keelstate.json --autostart --json
```

`reconcile` remounts only datasets where the bucket still names this host as owner and the epoch matches. Datasets taken over by another host are reported, not stolen.

Without `--autostart`, `reconcile` only checks and repairs local state; it does not
restart stopped datasets. `--dataset <dataset>` limits the command to one dataset.

The following concurrency behavior is available on `main` and planned for 0.1.3.
When several datasets need to restart, `reconcile --autostart` opens up to three
at a time, limited by the CPUs available to the process. Each dataset
keeps its own lock and ownership checks, and a failure in one dataset does
not stop the others from being processed.

```bash
# Restart up to two datasets at a time
keelstate reconcile --config keelstate.json --autostart --parallel 2 --json

# Restart one dataset at a time
keelstate reconcile --config keelstate.json --autostart --parallel 1 --json
```

`--parallel N` accepts 1–8. An explicit value above 1 requires `--autostart` and
is not limited by the CPU count, only by the number of datasets. Invalid values,
or values above 1 without `--autostart`, cause exit code `2`.
If the process cannot read its CPU affinity, Keelstate uses the system's CPU
count. Legacy scripts can still use `--p PATH` as an abbreviation for
`--pp-bin PATH`; use the full option names in new scripts.

`reconcile --autostart` falls back to sequential restarts, even when `--parallel`
is greater than 1, if:

- datasets use different registries, or their local or remote storage paths overlap, or a path uses an unexpected symlink;
- starting all candidates would exceed `admission.max_mounts` when added to the other active mounts;
- available memory is below `admission.mem_floor_mib` plus `admission.safety_reserve_mib` and the estimated `admission.per_mount_peak_mib` for every candidate;
- the monthly Class A usage plus an estimate of 300 requests per candidate reaches `budget.class_a_hard_limit`, or any candidate is within 300 requests of `budget.per_volume_class_a_hard_limit` (a limit of 0 disables that limit);
- planning cannot read the configuration or local state. The sequential path then reports the error.

Before admitting each concurrent restart, Keelstate checks the mount, memory and
Class A limits again. If the capacity or budget headroom is short while other
restarts are running, it waits for them to finish. A restart that runs alone uses
the normal sequential admission rules.

Results appear in the `actions` array in dataset order. Check every entry,
including `action`, `reason` and any nested `exit_code`. A dataset taken over by
another host is reported as `refused_autostart` with `owned_by_other_host`
(normally exit code `4`). If a dataset fails during restart, the command normally
exits with `6`, even when that entry's own `exit_code` is different, for example
`7` for a mount, memory or budget limit. PITR health alerts can take precedence.

If a replication daemon reports `epoch_moved_externally` for a dataset whose owner is still this host, check `status`; if the owner is this host, resume the dataset.

A replaced machine may lose background services. Check that the replication daemon and any watcher are running after a restart; in the reference deployment the daemon stayed down for about 10 minutes after a platform replacement until it was restarted by hand.

## Exit codes

| Code | Meaning | What to do |
|---|---|---|
| 0 | Success | |
| 2 | Invalid configuration, or sync profile mismatch | Fix the config; to change profile, unmount and promote again |
| 3 | Missing or rejected credentials, invalid ZeroFS password, FUSE or sudo unavailable, ZeroFS missing, CAS probe failed | Fix the environment or credentials; `preflight` checks most prerequisites |
| 4 | Fenced: another host owns the dataset, or the epoch moved | Do not retry by force. Check `status`. Treat the local copy as stale |
| 5 | Flush failed or timed out, transient S3 or owner-check error, corrupt usage ledger | Retry transient errors with backoff. For `corrupt_usage_ledger`, inspect and repair `r2_usage.json` first. On `unmount_flush_failed`, do not kill ZeroFS or force-unmount FUSE |
| 6 | Not mounted, missing runtime config, or mount failed | Check the mount. From a stale writer, treat `rc=6` like `rc=4` |
| 7 | Mount limit or memory limit, or budget hard limit reached | Unmount an idle dataset or wait for the budget window |

## Safety rules

- Never kill ZeroFS or force-unmount FUSE after `unmount_flush_failed`; retry `keelstate unmount` once storage is reachable.
- Never resume replication on the primary after a standby wrote to the dataset until the standby's changes have been pulled back and reviewed.
