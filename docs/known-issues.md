# Known issues in Keelstate v0.1.2

This page lists known issues of the v0.1.2 release, including experimental features that are off by default. General limitations are in the [README](https://github.com/xgluko/keelstate#limitations).

## Defaults

| Feature | v0.1.2 default |
|---|---|
| Point-in-time history (PITR), `keelstate history` | Off (`pitr_enabled=false`) |
| SQLite WAL lane, `keelstate sqlite-lane` | Off (needs `--enable-sqlite-lane` or `sqlite_lane.enabled=true`) |
| Orphan segment sweeper, `keelstate sweep-orphans` (unreleased, on `main`) | Off (needs `--enable-orphan-sweep`; deletes only with `--apply`) |
| Lease polling for shorter stale reads | Off (`fencing_poll_secs=0`) |
| Priority-lane cadence, `keelstate cadence --priority` | 30 s, lengthened by the budget guard |

## Experimental history (PITR)

PITR remains experimental, off by default, and restore-to-path only. Don't
rely on PITR as the only backup.

The following races affected v0.1.1 when PITR was enabled; they are resolved
in v0.1.2. Coverage is in `tests/test_pitr_r01_r04_races.py`,
`tests/test_m9_lock_invariants.py`, `tests/test_pitr_core_port.py`, and
`tests/test_pitr_controller_port.py`. Enabling history on all volumes remains
postponed.

- **R-01 — resolved in v0.1.2.** An expired or delayed handover cannot resume with an old ring baseline and discard later committed snapshots.
- **R-02 — resolved in v0.1.2.** The ring fence preserves snapshots committed around handover CAS, including mixed PITR-on/PITR-off and old/new writer transitions.
- **R-03 — resolved in v0.1.2.** Ring migration or repair requires explicit `pitr-check` confirmation and matching storage identity and instance lifetime, in either PITR mode.
- **R-04 — resolved in v0.1.2.** Freeze changes the ring ETag before owner CAS, fencing stale conditional writes; repeated fences and committed return-promotion retries preserve committed history.
- Lower severity: the string `"false"` in `pitr_enabled` is treated as enabled. Use a JSON boolean.
- In-place `restore --promote` is refused with exit code 2 unless both `--experimental-promote` and `KEELSTATE_EXPERIMENTAL_PROMOTE=1` are set. That code is experimental and not supported.
- History needs the Python package `cryptography>=51.0.1`. Without it, the other `keelstate` commands still work.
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

## Orphan segment sweeper (unreleased, on main)

`keelstate sweep-orphans` supports only standard, independent datasets on stock ZeroFS 2.3.7. Its final checks and DELETE are not atomic. Apply runs keep a verified quarantine copy of every deleted segment, restore it when a change is detected right after DELETE or when a later run finds it referenced again, and expire copies after the grace period. A reference that appears after the copy expired cannot be restored, so apply deletions only during a maintenance window. See [Orphan segment sweeper](orphan-sweeper.md).
