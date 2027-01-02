# Optional orphan segment sweeper

This command is available on `main` and planned for 0.1.3. It is not available in `v0.1.2`.

A fenced writer can upload a ZeroFS segment after a takeover, even though that
writer can no longer commit the segment to the database. These unreferenced
segments consume storage. Keelstate provides a manual, opt-in command to remove
them from a dataset stored by **stock ZeroFS 2.3.7**:

```bash
# Default: disabled, no storage requests
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset

# Show what would be deleted
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep

# Delete candidates after reviewing the dry-run output
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep --apply
```

The command is separate from mounting, promotion, and `keelstate history prune`.
Those operations never run it, and disabling it adds no requests to S3.
Enabling it without `--apply` performs a dry run. `--apply` without
`--enable-orphan-sweep` is rejected.

## Recommended maintenance procedure

1. Stop writers and stop PITR snapshot jobs for the dataset. Unmount the dataset
   on every host, and stop any fenced writers that are still running.
2. Run the enabled command as a dry run and inspect `would_delete` and `kept`.
3. Run it with `--apply`, then remount the dataset normally.

S3 deletion is not an atomic transaction with ownership or manifest changes.
Each final read covers a different point in time. A change after the relevant
read can still race with DELETE, even while the other checks are running.

## Quarantine and restore

To make such a race recoverable, `--apply` first copies each candidate with a
server-side copy to `<prefix>_grail_meta/<dataset>/orphan-quarantine/<segment>/<copy-id>` (a separate copy for every deletion), outside
the dataset and PITR roots, and verifies the copy byte for byte. It repeats the
final checks, then deletes the segment. After the DELETE it lists the key and
checks ownership, metadata and references again. If anything changed, or the
check itself fails, the segment is written back from quarantine with a conditional
PUT (`If-None-Match: *`), so an object that reappeared is never overwritten.
The run then stops with `concurrent_change` or the original error.
Segments larger than 256 MiB are not restored automatically. In that case the
run stops with `restore_failed`, the copy stays in quarantine, and the segment
must be restored manually from that copy. The report lists these segments in `restored` and keeps them out of
`deleted`. If the restore fails, the run stops with `restore_failed` and
`restore_failed.quarantine` names the copy to recover from.

Every later `--apply` inspects the quarantine first. A quarantined segment that
is missing from `segments/` but referenced again (copies of one segment must be
identical, otherwise the run stops for inspection), for example because a delayed
WAL landed after the sweep, is restored and reported in `restored`. A copy is
removed once it is older than the grace period and its segment is either still
present or still unreferenced (`quarantine_expired`). Copies younger than that
are listed in `quarantined`. Dry runs never write, restore or expire copies.

If a DELETE fails with an unknown outcome, its quarantine copy is kept, because
the DELETE may still complete later. Copies are created only if absent, and a copy that
fails verification is removed again. Before expiring a copy whose segment is missing, the sweeper
re-reads ownership, metadata and references; if the segment exists again, the
copy is never removed while the segment exists, because the copy may belong to a
deletion that is still in progress. The retention period is counted from an
empty marker `<copy>.retained` written after the DELETE.

Each deletion adds one copy, a listing, verification reads and the post-delete
checks, so an apply run uses more Class A requests than before.

If the Class A budget runs out during the checks after DELETE, the run stops
with the budget error and does not restore. The deletion is listed in
`unverified_deletes`, and its copy stays in quarantine. The next `--apply` run
restores the segment if it is referenced again.

A reference that appears only after the quarantine copy has expired cannot be
restored automatically. Run destructive sweeps during a maintenance window.
A delayed upload that lands after a sweep is left for a later sweep.

## Options and credentials

| Option | Default | Meaning |
|---|---|---|
| `--enable-orphan-sweep` | off | Inspect the dataset |
| `--dry-run` | on | Report candidates; delete nothing |
| `--apply` | off | Delete verified candidates |
| `--grace SECONDS` | 3600 | Minimum segment age; cannot be less than 600 |
| `--max-delete N` | 100 | Maximum segments deleted in one invocation, up to 10000 |
| `--max-class-a N` | unset | Positive cap on Class A requests in this invocation, in addition to monthly limits |

The command always writes JSON. `--config`, `--r2-config` and `--registry-dir`
select the configuration file, storage configuration and local registry.
`--dataset` is required when the sweeper is enabled. `--apply` and `--dry-run`
cannot be combined.

```bash
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep --dry-run --grace 3600 --max-delete 100 --max-class-a 100 --json
```

`kept` maps each retained segment to a reason, such as `referenced`,
`current_or_future_epoch`, `within_grace`, `unrecognized_segment_key`,
`unverified_segment` or `delete_limit`.

The command uses the same configuration and environment credentials as
`keelstate`: `GRAIL_BUNDLE`, or S3 credentials plus `GRAIL_MASTER_KEY` or
`ZEROFS_PASSWORD`. If the dataset has PITR history, `GRAIL_BUNDLE` or
`GRAIL_MASTER_KEY` must provide the master key so the command can verify that
history.

The sweeper requires Python 3.11 or later and `cryptography>=44`.
Installing `keelstate[history]` provides a newer version. The sweeper checks
the dependency before making any storage request.
ZeroFS metadata compressed with Zstandard is decoded
with Python 3.14's standard library, the optional `zstandard` package, or the
system `libzstd` library. LZ4 and FlatBuffers are decoded by Keelstate itself.
If a required decoder is missing, the command stops without deleting anything.

## Request budgets

Both dry runs and apply runs check the local `r2_usage` ledger before every
storage request, including GET and DELETE. The monthly limits in the config's
`budget` section are `class_a_hard_limit` for the host and the optional
`per_volume_class_a_hard_limit` for the dataset. Reaching either stops the
next request. Before sending each LIST page, the sweeper also checks the
proposed host and dataset totals and records the attempt under the same ledger
lock. If either total would exceed its limit or the lock times out, the
sweeper sends nothing. Concurrent sweepers sharing a ledger cannot reserve
the same remaining request. Limits are per host. Other clients can still
append usage to independent journals after the reservation check or consume
budget without enforcing these limits.

Each LIST page counts as one Class A attempt, including failed attempts.
The sweeper disables automatic retries and treats redirects as failures,
including when using an HTTP proxy. `--max-class-a N` prevents a further
Class A request after N attempts. The report includes `class_a_requests` and
all confirmed deletions in `deleted`, even if the final checks hit a limit.

## What is protected

- Segment counters and file-extent pointers in the latest manifest, WAL files
  (including WAL files newer than the manifest), and every checkpoint retained
  by SlateDB. Older row versions still present in that metadata are also treated
  as references, which can retain additional unused segments.
- Segments written by the current or a future writer epoch.
- Segments younger than the grace period, segments with unrecognized keys, and
  segments whose footer or authenticated directory cannot be verified.
- Every object outside the selected dataset's `segments/` directory.

Keelstate PITR snapshots store their own encrypted copies of file contents in
separate `.kpack` objects. The sweeper decrypts and verifies every retained
snapshot manifest and never deletes PITR objects. It aborts if retained history
is missing, corrupt, in an unsupported format, or being published or handed over.

Both modes compare the epoch in `owner.json` with the PITR ring owner epoch
(the highest of `owner_epoch`, `writer_epoch` and `head_epoch`). The ring can
lag behind the owner. At least one of those fields must be present and each
present field must be a non-negative JSON integer. A ring ahead of the owner at
startup or a change to either epoch during the sweep aborts the run.

Before each DELETE the sweeper reads references again from the latest
manifest, retained checkpoints, compacted SSTs and WAL. It rechecks ownership,
the ZeroFS key, PITR state and metadata listings. The change check covers
every object under `compacted/`, including nested and unfamiliar names.
A metadata change stops the sweep. A candidate already found to have changed
is kept. Immediately before each DELETE the sweeper fetches the owner and
ring (including a check for a newly created ring), lists the entire dataset
again, and fetches the owner once more. Any difference from the last snapshot
stops the run. This costs one additional Class A request per listing page and
three GETs per deletion.
Only verified objects under `<dataset>/segments/` can be deleted. Even
orphaned compacted SSTs are left alone.

## Unsupported data and errors

The command refuses cloned SlateDB databases, unknown storage layouts
(including nested branches), and ZeroFS native high-availability replication.
Only use it for standard, independent Keelstate datasets that do not share
segment objects with another database.

Missing or unreadable metadata, an incomplete listing, or a storage error aborts
the command. If a DELETE returns an error, the command does not retry it and
reports `delete_outcome_unknown`; run a new dry run to see the current state.
An aborted command can have deleted some previously verified orphans. Those
deletions are listed in `deleted`.

| Reason | Exit | Meaning |
|---|---|---|
| `sweeper_disabled`, `invalid_args`, `invalid_config`, `invalid_dataset_id` | 2 | Invalid option combination, missing dataset, or invalid configuration |
| `missing_credentials`, `missing_master_key` | 3 | S3 credentials, dataset password, or the master key needed for PITR history are missing |
| `delete_failed` | 5 | DELETE returned an error; the deletion may or may not have happened |
| `pitr_pending` | 6 | A PITR snapshot publication or handover is pending |
| `pitr_unsupported` | 6 | PITR history uses unsupported metadata |
| `unsupported_storage_layout` | 6 | The dataset is a branch or replica, or uses an unsupported storage layout |
| `metadata_unreadable` | 6 | ZeroFS metadata could not be decoded or verified |
| `sweep_aborted` | 6 | A storage read or listing, or another check, failed |
| `owner_invalid` | 8 | `owner.json` is missing or invalid at the start of the sweep |
| `pitr_corrupt` | 6 | PITR metadata is corrupt or the initial ring epochs are missing or invalid |
| `epoch_mismatch` | 8 | The PITR ring starts ahead of the owner |
| `epoch_moved` | 4 | The owner or ring epoch changed during the sweep |
| `concurrent_change` | 4 | Other protected metadata changed |
| `clock_skew` | 4 | Local clock is more than 120 seconds ahead of storage time, or storage time is unavailable; the segment was not deleted |
| `r2_class_a_hard_limit` | 7 | A monthly Class A limit was reached |
| `class_a_budget_exhausted` | 7 | Another Class A request would exceed `--max-class-a` |
| `r2_usage_unavailable` | 7 | The sweeper could not check or record usage |
| `sweeper_unavailable` | 3 | A required dependency is missing or too old |
| `restore_failed` | 6 | A deleted segment had to be restored and the restore failed; recover it from the quarantine copy named in the report |

See [Troubleshooting the 0.1.3 commands](troubleshooting.md#troubleshooting-the-013-commands) for recovery steps.

## Tests

```bash
python3 tests/test_orphan_sweeper.py
python3 tests/test_orphan_sweeper_faults.py
python3 tests/test_orphan_sweeper_hardening.py
python3 tests/test_orphan_sweeper_atomicity.py
```

The tests use a fixture created by stock ZeroFS 2.3.7 from synthetic data. The
fixture password is a public, lab-only value in the test file.
