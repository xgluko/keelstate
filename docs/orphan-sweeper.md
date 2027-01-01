# Optional orphan segment sweeper

A fenced writer can upload a ZeroFS segment after a takeover, even though that
writer can no longer commit the segment to the database. These unreferenced
segments consume storage. Keelstate provides a manual, opt-in command to remove
them from a dataset stored by **stock ZeroFS 2.3.7**:

\`\`\`bash
# Default: disabled, no storage requests
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset

# Show what would be deleted
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep

# Delete candidates after reviewing the dry-run output
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep --apply
\`\`\`

The command is separate from mounting, promotion, and \`keelstate history prune\`.
Those operations never run it, and disabling it adds no requests to S3.
Enabling it without \`--apply\` performs a dry run. \`--apply\` without
\`--enable-orphan-sweep\` is rejected.

## Recommended maintenance procedure

1. Stop writers and stop PITR snapshot jobs for the dataset. Unmount the dataset
   on every host, and stop any fenced writers that are still running.
2. Run the enabled command as a dry run and inspect \`would_delete\` and \`kept\`.
3. Run it with \`--apply\`, then remount the dataset normally.

S3 deletion is not an atomic transaction with ownership or manifest changes.
The command detects changes up to its final recheck, but it cannot atomically
exclude a change between that recheck and DELETE. Run destructive sweeps only
during a maintenance window. A delayed upload that lands after a sweep is left
for a later sweep.

## Options and credentials

| Option | Default | Meaning |
|---|---|---|
| \`--enable-orphan-sweep\` | off | Inspect the dataset |
| \`--dry-run\` | on | Report candidates; delete nothing |
| \`--apply\` | off | Delete verified candidates |
| \`--grace SECONDS\` | 3600 | Minimum segment age; cannot be less than 600 |
| \`--max-delete N\` | 100 | Maximum segments deleted in one invocation, up to 10000 |

The command uses the same configuration and environment credentials as
\`keelstate\`: \`GRAIL_BUNDLE\`, or S3 credentials plus \`GRAIL_MASTER_KEY\` or
\`ZEROFS_PASSWORD\`. If the dataset has PITR history, \`GRAIL_BUNDLE\` or
\`GRAIL_MASTER_KEY\` must provide the master key so the command can verify that
history.

It requires Python 3.11 or later and \`cryptography>=51.0.1\`
(\`keelstate[history]\`). ZeroFS metadata compressed with Zstandard is decoded
with Python 3.14's standard library, the optional \`zstandard\` package, or the
system \`libzstd\` library. LZ4 and FlatBuffers are decoded by Keelstate itself.
If a required decoder is missing, the command stops without deleting anything.

## What is protected

- Segment counters and file-extent pointers in the latest manifest, WAL files
  (including WAL files newer than the manifest), and every checkpoint retained
  by SlateDB. Older row versions still present in that metadata are also treated
  as references, which can retain additional unused segments.
- Segments written by the current or a future writer epoch.
- Segments younger than the grace period, segments with unrecognized keys, and
  segments whose footer or authenticated directory cannot be verified.
- Every object outside the selected dataset's \`segments/\` directory.

Keelstate PITR snapshots store their own encrypted copies of file contents in
separate \`.kpack\` objects. The sweeper decrypts and verifies every retained
snapshot manifest and never deletes PITR objects. It aborts if retained history
is missing, corrupt, in an unsupported format, or being published or handed over.

Before the first deletion and before every subsequent deletion, the command
rechecks ownership, manifests, WAL, ZeroFS key, and PITR state. Any observed
change aborts the remaining sweep. A candidate that was rewritten is kept.

## Unsupported data and errors

The command refuses cloned SlateDB databases, unknown storage layouts
(including nested branches), and ZeroFS native high-availability replication.
Only use it for standard, independent Keelstate datasets that do not share
segment objects with another database.

Missing or unreadable metadata, an incomplete listing, or a storage error aborts
the command. If a DELETE returns an error, the command does not retry it and
reports \`delete_outcome_unknown\`; run a new dry run to see the current state.
An aborted command can have deleted some previously verified orphans. Those
deletions are listed in \`deleted\`.

## Tests

\`\`\`bash
python3 tests/test_orphan_sweeper.py
\`\`\`

The tests use a fixture created by stock ZeroFS 2.3.7 from synthetic data. The
fixture password is a public, lab-only value in the test file.
