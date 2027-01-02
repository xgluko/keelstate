# Daemon parity vectors

`tests/fixtures/daemon-parity/*.json` are golden traces of the Python fleet daemon
(`fleet/keelstate-watch-sync.py`). Each file is language-neutral JSON, so the Rust
`keelstate watch-sync` and other ports can replay the same scenarios with their own
simulator and compare the result. `tests/test_daemon_parity_vectors.py` checks in CI that
the Python daemon still reproduces every vector.

Covered: deferred PITR (cadence, pre-unmount snapshot, deletes and SQLite, legacy backlog,
failed snapshot retried after restart, PITR disabled), budget halt, fencing (foreign owner,
external epoch move, takeover between guard and flush), S3 outages (wrapped CAS timeout,
`s3_error`, dead-mount bound), an ambiguous promote that commits without local evidence,
operator resume of an idle epoch,
and adoption of an epoch moved by this host's own ambiguous promote.

Adoption vectors set `setup.promote_evidence`. The simulator then models `grailctl promote`'s
durable attempt record: it writes `promote_handover.json` next to the registry `state.json`
(deterministic `promote_id` `promote-0001`, `promote-0002`, ...), stores the committed id as the
remote owner `promote_id`, and `status` reports `r2_promote_id`, `local_epoch`, `fenced` and
`fenced_epoch_lag_only` like real `grailctl status`. A fault with `"evidence": true` commits and
records its own id; `"evidence": "other_attempt"` commits a different id. `expect.promote_handover`
and `expect.remote_promote_id` are recorded for these vectors.

## Format (schema `keelstate.daemon-parity/v1`)

| Field | Meaning |
|---|---|
| `setup.preset` | `fresh` (unmounted volume at epoch 9, one file, one SQLite db), `legacy_unmounted` (an older daemon left an unmounted volume with a pending snapshot: `flushed_at` after the last snapshot), `idle_after_same_host_promote` (legacy state, no pending snapshot, remote and local epoch 10, daemon still knows 9). |
| `setup.promote_evidence` | Model `promote_handover.json` evidence and the status promote fields (see above). |
| `setup.*` | `pitr_enabled`, `idle_unmount_secs`, `owner`, `r2_epoch`, `budget`, `status_reports_fencing` (status adds `fenced` and `local_epoch` like real `grailctl status`). |
| `faults[]` | `{id, op, rc, out, count?, commit?}`: while switched on, calls to `op` (`promote`, `export`, `flush`, `status`) return `rc`/`out`, at most `count` times. `commit: true` moves the remote epoch although the call failed. |
| `runs[]` | One entry per daemon process (a restart keeps the state directory). Each run is a list of `{t, actions}`; `t` is seconds after T0 = `1898861375.818559`. The daemon sleeps until the next step; after the last step the run ends. |
| actions | `write {path,value}`, `delete {path}`, `sqlite {value}`, `set {key,value}` (`fail_snapshot`, `race_on_flush`, `budget`, `owner`), `inc_r2_epoch`, `fault {id,on}`, `live_resume` (writes `resume-requests.json`). |
| `expect.calls` | Every storage call in order: `{op, args, flags}`; paths are `$ROOT`-relative and the migrate script is `$MIGRATE`. |
| `expect.volume` | Final local registry `state.json`. |
| `expect.dataset` | Final daemon state for the dataset (`paused_reason`, `known_epoch`, `pitr_pending`, retry counters, ...). `last_fp` is an opaque digest and recorded as `<opaque>`. |
| `expect.events` | The event log without `ts` and `pid`. |
| `expect.snapshots`, `expect.snapshot_matches_live`, `expect.last_snapshot` | Number of PITR snapshots, whether the last one equals the exported data, and its content (file name to value; `__db` is the SQLite db). |
| `expect.runs[]` | Checkpoint after each daemon process: number of calls so far, volume, dataset state and snapshot count. |

The replayer clears `GRAIL_*` and `KEELSTATE_*` environment variables. Daemon arguments are fixed: `--mode watch --debounce-secs 0 --max-dirty-age-secs 300
--min-sync-interval-secs 300 --idle-unmount-secs <setup or 600> --max-hot-mounts 2
--poll-secs 20 --scrub-interval-secs 0 --cheap-flags --promote-profile mirror`, time zone UTC.
Another implementation should compare at least `calls[].op`, `dataset.paused_reason`,
`dataset.known_epoch`, presence of `dataset.pitr_pending`, `volume.status`,
`volume.epoch` and `snapshots`; field-level differences in the rest are reported as DIFF.

Re-record after an intended behaviour change, and review the diff of the vectors:

    python3 tests/test_daemon_parity_vectors.py --record
    python3 tests/test_daemon_parity_vectors.py
