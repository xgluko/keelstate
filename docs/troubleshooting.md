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
| `8` | PITR ring epoch is ahead of `owner.json`. | Run `keelstate promote` to catch up `owner.json` to the fenced ring epoch; PITR snapshots and pruning stay blocked until ownership catches up. |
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

- **`pitr_unavailable` / missing `cryptography`:** Encrypted PITR operations (`"pitr_enabled": true`, `history snapshot`, `history restore`) require the Python package `cryptography>=51.0.1` and `GRAIL_MASTER_KEY`. If an automatic post-sync snapshot during `flush` cannot import this package, the data flush still succeeds (`rc=0`), while stderr warns and the JSON contains `pitr.ok: false` and `pitr.reason: "pitr_unavailable"` because no snapshot was created. Install or repair `cryptography`, then run `history snapshot`. Taking over a dataset with PITR **disabled** on a host without `cryptography` still succeeds and safely fences any existing `ring.json`.
- **`backend_changed` (`rc=6`):** Local state records the S3 endpoint, bucket, and prefix bound to a dataset so a host cannot silently promote against a different backend. If you intentionally moved a dataset to a new bucket/endpoint (or reused a `host_id` in a test harness), unmount first and run `keelstate pitr-reset-storage --config <config> --dataset <dataset> --json` (or use a fresh `--registry-dir`).
- **`Destination ... already exists; refusing to overwrite without --promote` (`rc=6`):** `history restore --to <dir>` is restore-to-path only by default and requires `<dir>` not to exist yet so it never overwrites live data. Pass a new target directory path.
- **`ring_epoch_ahead` (`rc=8`):** A previous handover fenced `ring.json` to a higher epoch than `owner.json`. Run `keelstate promote` on the intended owner to reconcile `owner.json`.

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
