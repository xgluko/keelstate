# Known issues in Keelstate v0.1.1

This page lists known issues of the v0.1.1 release, including experimental features that are off by default. General limitations are in the [README](https://github.com/xgluko/keelstate#limitations).

## Defaults

| Feature | v0.1.1 default |
|---|---|
| Point-in-time history (PITR), `keelstate history` | Off (`pitr_enabled=false`) |
| SQLite WAL lane, `keelstate sqlite-lane` | Off (needs `--enable-sqlite-lane` or `sqlite_lane.enabled=true`) |
| Lease polling for shorter stale reads | Off (`fencing_poll_secs=0`) |
| Priority-lane cadence, `keelstate cadence --priority` | 30 s, lengthened by the budget guard |

## Experimental history (PITR)

PITR is experimental in v0.1.1, restore-to-path only. Known issue: snapshots can drop out of history under a concurrent or delayed (>30 s) handover. Don't rely on PITR as the only backup.

PITR is off by default. The races below apply when PITR is enabled. They remain open in v0.1.1. Fixes for these races (R-01 through R-04) are planned for v0.1.2. Enabling history on all volumes remains postponed.

- **R-01.** A live handover that pauses for more than 30 s before saving its baseline can resume and drop newer snapshots.
- **R-02.** Snapshots committed during a handover can be removed by the ring fence. This was found with mixed old and new writers, or with a writer that has PITR off in the early window of a handover.
- **R-03.** Recovery can report success when closing the baseline failed (HTTP 503). A later owner change can then hide a snapshot, and prune can delete its pack.
- **R-04 (partly open).** A standby with PITR off that takes over a dataset with PITR history does not fence the PITR ring, so an in-flight ring write from the old owner can become the latest.
- Two review findings on the history fixes (a stale open baseline, and a snapshot taken with PITR off during a handover with PITR on) are fixed in the straightforward sequence, but they are tied to R-02 and R-03, which remain open. The last history fix was not independently re-reviewed.
- Lower severity: the string `"false"` in `pitr_enabled` is treated as enabled. Use a JSON boolean.
- In-place `restore --promote` is refused with exit code 2 unless both `--experimental-promote` and `KEELSTATE_EXPERIMENTAL_PROMOTE=1` are set. That code is experimental and not part of v0.1.1.
- History needs the Python package `cryptography>=41`. Without it, the other `keelstate` commands still work.
- Without pruning, the history index grows: at a 5-minute snapshot cadence, one month is 8,928 entries (6.4 MB); after pruning it is 302 entries (218 KB). Run `scripts/keelstate-pitr-maintenance.py` daily when history is enabled. Keep the prune grace at 3,600 s or more, and do not snapshot from a paused or suspended host.

## Fencing

- **Default path, known P2: displaced predecessor on failback (review item P1-05, downgraded).** There are residual cases where a displaced predecessor is not recognised on failback, for example a lost compare-and-swap response followed by a failed read and HTTP 412, or an interrupted failback after the `promoting` state. No stale write to object storage was observed.
- **Default path, known P2: stopped promoter.** A reviewer reported that the watchdog exits while a promoter is stopped but alive. That case did not reproduce. A narrow artificial race remains: the watchdog can exit after seeing `Fenced` while a promoter writes `promoting`, and a promoter stopped indefinitely with `SIGSTOP` suppresses fencing. A manual `reconcile` cleared it.
- **Other P2 items from the same review:** a short window without a watchdog while the predecessor stops; a backend change while a local server is still running; earlier mount fields kept in the startup callback.
- **Upgrade note:** a mount created by an older version can keep `fencing_poll_secs=5` in its saved state, which cannot be told apart from an explicit experimental setting. Remount the dataset to get the default 0.
- **Experimental lease polling (`fencing_poll_secs` > 0), off by default.** Known issues that apply only when it is enabled:
  - `unmount` or `flush` can delay lease detach or expiry, or overwrite `lease_expired`;
  - a suspend shorter than the detection threshold can use an owner response received before the suspend;
  - a recovery remount can record `mount_id=None` or accept the successor's mount;
  - a recovery remount can give access back to a displaced writer based on a stale owner result.

## Sync cadence and SQLite lane

- The 30 s priority interval assumes the patched ZeroFS build. On stock ZeroFS with the daily sweep, the safe minimum is about 73–87 s for the measured fleet scenarios.
- The fleet sync daemon (`fleet/keelstate-watch-sync.py`) takes the priority-dataset interval from `keelstate cadence --priority`. It uses the fixed 90 s interval only when cadence is unavailable, or when `--priority-interval-secs` or `--no-priority-cadence` is set.
- The SQLite lane is a prototype and is off by default. With continuous writes to three databases for 8 hours a day at a 5 s interval, it uses about half of the monthly R2 free Class A allowance on its own, before the ZeroFS priority lane. Use a longer interval or stop it outside working hours.
- The SQLite lane assumes one writer of the lane within an epoch that uses a shared local state file. A write by another writer of the same epoch that does not change that file is not noticed until the next reconciliation.
