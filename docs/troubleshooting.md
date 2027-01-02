# Troubleshooting

`keelstate` (also available as `grailctl`) writes one JSON result to stdout and diagnostics to stderr. Start with the reported exit code and `keelstate status --config <config> --dataset <dataset> --json`; do not retry an operation with an unknown remote outcome until checking ownership.

## Exit codes

| Code | Meaning in `bin/grailctl` | What to check |
|---|---|---|
| `2` | Invalid arguments or configuration. | Check command help, option spelling, JSON syntax, dataset identifiers, `host_id` safety, and config values. |
| `3` | Missing/rejected credentials, invalid ZeroFS password, or missing prerequisites. | Check the S3 access key/secret and endpoint/bucket settings; use a ZeroFS password of at least 8 characters with no `$`; check `/dev/fuse`, `fusermount3`, the ZeroFS executable, and passwordless sudo if using `guard_mode=sudo`. |
| `4` | Epoch conflict, fenced writer, or another host owns the dataset. | Check `status` and the S3 owner/epoch. A stale writer must not continue writing; promote only after the previous writer is fenced. |
| `5` | S3/network error, timeout, or unknown remote outcome. | Check endpoint reachability, conditional-write support, bucket/prefix and provider response. A timeout can leave the result unknown: check `status` before retrying promotion or flush. |
| `6` | Local mount, daemon, restore destination, or storage-binding failure. | Check `status`, the mount path, `backend_changed` storage binding, and daemon logs. Resolve the local state before retrying. |
| `7` | Admission refused: mount limit, available-memory floor, or R2 Class A hard limit. | Check current mounts and available memory; inspect `keelstate usage` and the configured admission/budget limits before changing them. |
| `8` | PITR ring epoch is ahead of `owner.json`, or `sweep-orphans` found `owner.json` missing or invalid. | For `ring_epoch_ahead`, run `keelstate promote` to catch up `owner.json` to the fenced ring epoch; PITR snapshots and pruning stay blocked until ownership catches up. For the sweeper, first check `reason`; see below. |
| `9` | `pitr-check` timed out. | Check S3 reachability or raise `--timeout` / adjust `--confirm` and `--interval`. |
| `10` | `pitr-check`: the PITR dataset is not initialized (it has never been promoted, so neither `owner.json` nor `ring.json` exists). | Run `keelstate promote` to initialize it. `history list` on such a dataset returns an empty list with exit code 0, and `history restore` fails with exit code 2 (`No PITR ring found`). |

S3 HTTP 401/403 is mapped to exit code `3` by the epoch client. Other unexpected S3 responses and network/timeout failures are mapped to `5`; the exact message and HTTP status are printed on stderr.

## Installer and ZeroFS

The installer installs the coordinator files and checks that ZeroFS is executable, reports version 2.3.7, and (for the official binary) matches the pinned SHA-256. Keelstate `v0.1.2` ships stock ZeroFS 2.3.7 only. If a download or checksum check fails, use a trusted ZeroFS 2.3.7 binary and pass it with `--local-zerofs /path/to/zerofs`; the installer validates its SHA-256 before copying it. Do not bypass the version or hash check. For permission errors writing the default install locations, choose writable locations with `--prefix DIR` and `--bin-dir DIR`.

The installer does not install FUSE or `rclone`. `preflight` checks that `/dev/fuse` exists and `fusermount3` is discoverable in `PATH`. If either is missing, install the host's FUSE 3 package and make the device available to the process. If both checks pass but mounting still reports permission denied, check the device permissions and container/device passthrough for the user running Keelstate.

## Registry permissions and child process environment

Keelstate enforces `0700` permissions owned by the invoking user on `registry_dir` and rejects symlinks owned by another user or unsafe `host_id` values when using the default registry path. If a shared or group-writable directory was created externally, tighten it with `chmod 0700 <registry_dir>` or point `--registry-dir` to a private directory.

Child processes (ZeroFS, watchdogs, checkpoint tools) run with a sanitized environment stripped of S3 keys, volume passwords, and `GRAIL_MASTER_KEY` — ZeroFS reads credentials only from its `0600` TOML config.

## FUSE guard mode and stale mounts

`guard_mode=auto` uses `sudo` only when `sudo -n true` succeeds; otherwise it selects `rootless`. Explicit `guard_mode=sudo` requires passwordless sudo. The sudo mount uses FUSE access mode `all`; the rootless mount uses `owner`. Use rootless mode when the dataset only needs to be accessed by the invoking user. Do not switch to sudo just to hide a missing FUSE device or other mount error.

For `rc=6`, first inspect `keelstate status` and the recorded mount path. Use `keelstate unmount --config <config> --dataset <dataset> --json` for a managed mount. If a mount remains stale, verify its owner and mount identity before using host-level FUSE cleanup; do not blindly lazy-unmount a live writer or delete its runtime state.

The coordinator records the mount ID and checks it during cleanup, so a path alone is not enough to establish that a mount belongs to the current dataset process. Check the `status` result and daemon logs before manual cleanup.

## Status and configuration diagnostics

- **Missing bucket during promote (`rc=5`, `ro_password_check_failed`):** The read-only ZeroFS check received a `NoSuchBucket` response. Create the configured bucket or correct `r2.bucket` / `GRAIL_R2_BUCKET` and the endpoint, then run `keelstate preflight`. The message begins with `bucket_missing:`. The previous exit code and reason are preserved for compatibility. Promotion stops before changing ownership. Other failed or timed-out read-only checks still return `ro_password_check_failed` (`rc=5`).
- **`status` with `r2_ok: false`:** The CLI still prints local status as one JSON object and writes a warning to stderr. By default, an unavailable S3/R2 backend alone does not change the exit code; scripts should check `r2_ok` and `r2_error`. Use `keelstate status --config <config> --dataset <dataset> --json --fail-on-remote-error` to print the status and return a nonzero code: usually `3` for missing or rejected credentials, or `5` for network errors and timeouts. If `status` already returns a nonzero PITR exit code, that code is preserved. This option does not make any additional S3 requests.
- **Ignored `pitr` configuration:** PITR is controlled only by `"pitr_enabled": true` or `false` inside each dataset. The CLI warns on stderr and continues if it finds a dataset-level `pitr` key or a top-level `pitr` / `pitr_enabled` key. The warning does not include the configured value.

## PITR diagnostics

- **`dataset_unknown` / `dataset_missing` (`rc=2`):** `pitr-check` returns the same configuration-error code as the nested dataset result. If a fleet check also finds other PITR failures, their existing exit-code priority is retained (`8` for `ring_epoch_ahead`, otherwise normally `6`).
- **`AES-256-GCM authentication failed` (`rc=6`):** The master key in `GRAIL_MASTER_KEY` may not be the key used to create the snapshot, or the encrypted data is corrupted or belongs to another object. Retry with the original master key or restore a different snapshot.

- **`pitr_unavailable` / missing `cryptography` (`rc=3`):** Encrypted PITR operations (`"pitr_enabled": true`, `history snapshot`, `history restore`) require the Python package `cryptography>=51.0.1` and `GRAIL_MASTER_KEY`. If an automatic post-sync snapshot during `flush` cannot import this package, the data flush still succeeds (`rc=0`), while stderr warns and the JSON contains `pitr.ok: false` and `pitr.reason: "pitr_unavailable"` because no snapshot was created. Install or repair `cryptography`, then run `history snapshot`. Taking over a dataset with PITR **disabled** on a host without `cryptography` still succeeds and safely fences any existing `ring.json`.
- **`backend_changed` (`rc=6`):** Local state records the S3 endpoint, bucket, and prefix bound to a dataset so a host cannot silently promote against a different backend. If you intentionally moved a dataset to a new bucket/endpoint (or reused a `host_id` in a test harness), unmount first and run `keelstate pitr-reset-storage --config <config> --dataset <dataset> --json` (or use a fresh `--registry-dir`).
- **`Destination ... already exists; refusing to overwrite without --promote` (`rc=6`):** `history restore --to <dir>` is restore-to-path only by default and requires `<dir>` not to exist yet so it never overwrites live data. Pass a new target directory path.
- **`ring_epoch_ahead` (`rc=8`):** A previous handover fenced `ring.json` to a higher epoch than `owner.json`. Run `keelstate promote` on the intended owner to reconcile `owner.json`.

## Troubleshooting the 0.1.3 commands

The following cases apply to `main` and the upcoming 0.1.3. Read the `reason` field in the JSON output together with the exit code. `sweep-orphans` reports its scan and deletion results in JSON, including failures; argument-parsing errors are written only to stderr.

### `sweep-orphans`

A sweep that stops can already have deleted some verified orphans. Check `deleted` for confirmed deletions. On an aborted sweep, `would_delete` is empty; do not read that as proof that the dataset has no orphans. After fixing the cause, run a new dry run:

```bash
keelstate sweep-orphans --config /path/to/keelstate.json --dataset my-dataset \
  --enable-orphan-sweep --dry-run --json
```

| Exit | Reason | What to do |
|---|---|---|
| `2` | `sweeper_disabled` | `--apply` was given without enabling the sweeper. Review a dry run with `--enable-orphan-sweep` first, then add `--apply` in a maintenance window. |
| `2` | `invalid_args`, `invalid_config`, `invalid_dataset_id`, argument error | Pass `--dataset`, check the configuration, and use `--grace` of at least 600, `--max-delete` from 1 to 10000, and a positive `--max-class-a`. Do not combine `--apply` and `--dry-run`. |
| `3` | `sweeper_unavailable` | Install `cryptography>=51.0.1` in the Python environment used by Keelstate, or install `keelstate[history]`. If the message names a missing decoder, install `zstandard` or the system `libzstd`. |
| `3` | `missing_credentials` | Set the S3 access key and secret, and provide the dataset password with `ZEROFS_PASSWORD` or `GRAIL_MASTER_KEY`, or use `GRAIL_BUNDLE`. |
| `3` | `missing_master_key` | Provide the original master key through `GRAIL_MASTER_KEY` or `GRAIL_BUNDLE`. `ZEROFS_PASSWORD` alone cannot verify retained PITR snapshots. |
| `4` | `epoch_moved`, `concurrent_change` | Ownership, the PITR ring, or storage metadata changed during the sweep. Check `keelstate status --config <config> --dataset <dataset> --json`, stop all writers and snapshot jobs, unmount the dataset everywhere, and start a new dry run. |
| `5` | `delete_failed` | The key in `delete_outcome_unknown` may or may not have been deleted. The command does not retry DELETE. Check storage connectivity and delete permissions, then run a dry run to see the current state. |
| `6` | `pitr_pending` | Wait for the snapshot publication or handover to finish. If the pending state remains, inspect `keelstate pitr-check`. Do not delete pending markers by hand to force a sweep. |
| `6` | `pitr_corrupt` | Restore the missing or damaged PITR object from a backup, or investigate the retained history. Leave the sweeper stopped until the history verifies successfully. |
| `6` | `pitr_unsupported` | Use a Keelstate version that supports this history format. Do not delete the unsupported metadata. |
| `6` | `unsupported_storage_layout` | Do not sweep this dataset. Use the sweeper only on standard, independent datasets stored by stock ZeroFS 2.3.7. |
| `6` | `metadata_unreadable` | Check the dataset password and the integrity of the ZeroFS metadata named in `error`. |
| `6` | `sweep_aborted` | Read `error`. The sweeper also returns `6` when a listing or read is denied or fails, unlike the general mapping for `3` and `5`. Check the endpoint, bucket, read permissions and storage availability, then rerun a dry run. |
| `7` | `class_a_budget_exhausted` | The invocation reached `--max-class-a`. Choose a larger cap for a new dry run, or use a smaller `--max-delete` when applying. |
| `7` | `r2_class_a_hard_limit` | Check `keelstate usage --config <config> --json` and the `budget.class_a_hard_limit` and `budget.per_volume_class_a_hard_limit` settings. Wait for the next UTC month or deliberately change the limit. |
| `7` | `r2_usage_unavailable` | Check permissions and integrity of `r2_usage.json` and the usage journals in `registry_dir`. The sweeper stops when it cannot check or record usage. |
| `8` | `epoch_mismatch` | Run `keelstate pitr-check --config <config> --dataset <dataset> --confirm 1 --interval 0 --json`. If the ring is ahead, promote the dataset on the intended owner after confirming that the previous writer is stopped, then unmount it and run a new dry run. |
| `8` | `owner_invalid` | Check `--dataset`, the endpoint, `r2.bucket` and `r2.prefix`. The sweeper may be pointing at the wrong dataset. Do not promote an unexpected dataset just to clear this error. |

### `reconcile`, `status` and PITR

| Exit | Case | What to do |
|---|---|---|
| `2` | `reconcile`: `invalid_args` or invalid choice for `--parallel` | Use an integer from 1 to 8. For a value above 1, also pass `--autostart`. |
| `2` | `pitr-check`: `dataset_unknown` or `dataset_missing` | See [PITR diagnostics](#pitr-diagnostics). Add the dataset to `datasets` or correct its ID. |
| `3` | `history snapshot`, `history restore`: `pitr_unavailable` | Install `cryptography>=51.0.1` for the Python interpreter that runs Keelstate and retry. This error does not mean that the snapshot failed authentication. |
| `3`, `5` | `status --fail-on-remote-error`: `r2_ok: false` | The JSON still contains local status. Check `r2_error`, then fix credentials or access policy for `3`, or restore endpoint connectivity for `5`. Remove `--fail-on-remote-error` only if scripts should handle `r2_ok` themselves. |
| `4` | `reconcile`: `refused_autostart`, `owned_by_other_host` | Another host owns the dataset. Use `status` on that dataset and stop writers on the old host before planning any takeover. |
| `4` | `history prune`: `epoch_fenced` | Run `status` and prune on the current owner. If you passed `--expected-epoch`, check that it matches the current writer epoch. |
| `5` | `promote`: `bucket_missing` | See [Status and configuration diagnostics](#status-and-configuration-diagnostics). |
| `6` | `reconcile`: one or more entries with `action: "error"` | Inspect each entry in `actions`. Other datasets may have restarted successfully. For a nested `exit_code` of `7`, unmount an idle dataset, free memory, or check usage, then rerun `reconcile --autostart`. |
| `6` | `history snapshot`: `pitr_error`, snapshot aborted while inspecting or reading a source file | Fix read permissions or close open files, raise the open-file limit (`ulimit -n`) if descriptors ran out, or free memory. Retry the snapshot; the aborted run did not publish one. |
| `6` | `history prune`: `Fail-closed GC abort` | Check the retained snapshots with `keelstate history list --config <config> --dataset <dataset> --verify --json`. Recover missing or corrupt history from backup before pruning again. |
| `6` | `history prune`: grace period below 600 seconds | Use the default grace period or a value of at least 600. Use `--unsafe-grace` only when no writer can be running. |

## Rollback to `v0.1.3` from a later version

- **Rollback to v0.1.3 with a pending operator resume:** The current fleet sync daemon binds an operator resume to the epoch recorded in `resume_epoch` and keeps `resume_accept_epoch` until the volume is mounted or promoted. `v0.1.3` ignores `resume_epoch`. If `resume_accept_epoch` is still set, the older daemon can accept a later epoch that the operator did not approve, when this host owns the dataset or no owner exists. Before rolling back, stop the daemon and check the datasets in its state file (`watch-sync.json` by default). If any dataset still has `resume_accept_epoch`, either complete that resume on the current version by syncing the dataset, or, with the daemon stopped, remove `resume_accept_epoch` and set `paused_reason` to `rollback_pending_resume` for that dataset. After rolling back, check the owner and epoch before resuming it again.
- Before rolling S3 datasets back to `v0.1.3`, see [Upgrading from v0.1.3](examples.md#upgrading-from-v013-to-the-upcoming-014). `v0.1.3` cannot serve native ZFS datasets; migrate those back to S3 first.

## Upgrade and rollback caveats (`v0.1.1 ↔ v0.1.2`)

- **Always unmount before upgrading** from `v0.1.1` to `v0.1.2` (especially in experimental lease mode `fencing_poll_secs > 0`) so no `v0.1.1` writer or watchdog stays active.
- **Never roll PITR datasets back to `v0.1.1`:** `v0.1.1` lacks `R-01..R-04` ring fencing and `pitr_ring` handover coordination.
- **Merge usage journals before rolling back non-PITR datasets:** Stop active workloads and run `keelstate usage` (or `keelstate status`) on every host before downgrading; `v0.1.1` does not read the separate `r2_usage.spill.jsonl` journals.
- **SEC-03 rollback caveat:** Promoting on `v0.1.1` overwrites `owner.json` with the weaker legacy v1 HMAC password verifier.

## S3 errors and clock skew

Exit `3` on an access-denied response means to check the access key, secret, bucket policy and endpoint. A bucket-not-found response is also an access/configuration failure. Keelstate's epoch protocol requires conditional writes (`If-Match` / `If-None-Match`); confirm that the selected S3-compatible service supports them.

The SigV4 client signs requests using the machine's current UTC time. If the provider response reports `RequestTimeTooSkewed` or a signature error, compare the host clock with UTC (`date -u`) and restore time synchronization before retrying. The client reports provider/network errors; it does not adjust the host clock.

## Local S3 testing

`demo/takeover-failback-demo.sh --fast` starts a local `rclone serve s3` server automatically and uses temporary demo credentials, so it needs no cloud account. If rclone is not found, put it on `PATH` or set `RCLONE_BIN=/path/to/rclone`. `rclone` is not installed by the installer and is not part of a default Ubuntu install. The Ubuntu 24.04 package is rclone 1.60, which lacks the `serve s3` command the demo uses, so install a current release without sudo: `mkdir -p "$HOME/bin" && curl -fsSL https://downloads.rclone.org/rclone-current-linux-amd64.zip -o /tmp/rclone.zip && unzip -q -o /tmp/rclone.zip -d /tmp && cp /tmp/rclone-*-linux-amd64/rclone "$HOME/bin/"`. The demo finds `rclone` on `PATH` (the commands above put `$HOME/bin` there) or in `$HOME/.local/bin`; otherwise set `RCLONE_BIN`. Without it the demo exits with code 3 and `rclone not found (needed for the local S3 server)`. Use `DEMO_S3_ENDPOINT` and the corresponding demo environment variables only when intentionally targeting an external S3-compatible test bucket; use a dedicated bucket or prefix.

For a reproducible local run, use a short temp directory (`export TMPDIR=/tmp`) before starting Keelstate. ZeroFS opens Unix-domain sockets under its runtime directory, and a deeply nested temporary path can prevent the socket from being created.
