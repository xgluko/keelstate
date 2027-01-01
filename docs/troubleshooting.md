# Troubleshooting

`keelstate` (also available as `grailctl`) writes one JSON result to stdout and diagnostics to stderr. Start with the reported exit code and `keelstate status --config <config> --dataset <dataset> --json`; do not retry an operation with an unknown remote outcome until checking ownership.

## Exit codes

| Code | Meaning in `bin/grailctl` | What to check |
|---|---|---|
| `2` | Invalid arguments or configuration. | Check command help, option spelling, JSON syntax, dataset identifiers and config values. |
| `3` | Missing/rejected credentials, invalid ZeroFS password, or missing prerequisites. | Check the S3 access key/secret and endpoint/bucket settings; use a ZeroFS password of at least 8 characters with no `$`; check `/dev/fuse`, `fusermount3`, the ZeroFS executable, and passwordless sudo if using `guard_mode=sudo`. |
| `4` | Epoch conflict, fenced writer, or another host owns the dataset. | Check `status` and the S3 owner/epoch. A stale writer must not continue writing; promote only after the previous writer is fenced. |
| `5` | S3/network error, timeout, or unknown remote outcome. | Check endpoint reachability, conditional-write support, bucket/prefix and provider response. A timeout can leave the result unknown: check `status` before retrying promotion or flush. |
| `6` | Local mount or daemon failure; a requested mount may no longer be present. | Check `status`, the mount path and daemon logs. Resolve the mount state before retrying. |
| `7` | Admission refused: mount limit, available-memory floor, or R2 Class A hard limit. | Check current mounts and available memory; inspect usage and the configured admission/budget limits before changing them. |

S3 HTTP 401/403 is mapped to exit code `3` by the epoch client. Other unexpected S3 responses and network/timeout failures are mapped to `5`; the exact message and HTTP status are printed on stderr.

## Installer and ZeroFS

The installer installs the coordinator files and checks that ZeroFS is executable, reports version 2.3.7, and (for the official binary) matches the pinned SHA-256. If a download or checksum check fails, use a trusted ZeroFS 2.3.7 binary and pass it with `--local-zerofs /path/to/zerofs`; the installer validates its SHA-256 before copying it. Do not bypass the version or hash check. For permission errors writing the default install locations, choose writable locations with `--prefix DIR` and `--bin-dir DIR`.

The installer does not install FUSE or `rclone`. `preflight` checks that `/dev/fuse` exists and `fusermount3` is discoverable in `PATH`. If either is missing, install the host's FUSE 3 package and make the device available to the process. If both checks pass but mounting still reports permission denied, check the device permissions and container/device passthrough for the user running Keelstate.

## FUSE guard mode and stale mounts

`guard_mode=auto` uses `sudo` only when `sudo -n true` succeeds; otherwise it selects `rootless`. Explicit `guard_mode=sudo` requires passwordless sudo. The sudo mount uses FUSE access mode `all`; the rootless mount uses `owner`. Use rootless mode when the dataset only needs to be accessed by the invoking user. Do not switch to sudo just to hide a missing FUSE device or other mount error.

For `rc=6`, first inspect `keelstate status` and the recorded mount path. Use `keelstate unmount --config <config> --dataset <dataset> --json` for a managed mount. If a mount remains stale, verify its owner and mount identity before using host-level FUSE cleanup; do not blindly lazy-unmount a live writer or delete its runtime state.

The coordinator records the mount ID and checks it during cleanup, so a path alone is not enough to establish that a mount belongs to the current dataset process. Check the `status` result and daemon logs before manual cleanup.

## S3 errors and clock skew

Exit `3` on an access-denied response means to check the access key, secret, bucket policy and endpoint. A bucket-not-found response is also an access/configuration failure. Keelstate's epoch protocol requires conditional writes (`If-Match` / `If-None-Match`); confirm that the selected S3-compatible service supports them.

The SigV4 client signs requests using the machine's current UTC time. If the provider response reports `RequestTimeTooSkewed` or a signature error, compare the host clock with UTC (`date -u`) and restore time synchronization before retrying. The client reports provider/network errors; it does not adjust the host clock.

## Local S3 testing

`demo/takeover-failback-demo.sh --fast` starts a local `rclone serve s3` server automatically and uses temporary demo credentials, so it needs no cloud account. If rclone is not found, put it on `PATH` or set `RCLONE_BIN=/path/to/rclone`. Use `DEMO_S3_ENDPOINT` and the corresponding demo environment variables only when intentionally targeting an external S3-compatible test bucket; use a dedicated bucket or prefix.

For a reproducible local run, use a short temp directory (`export TMPDIR=/tmp`) before starting Keelstate. ZeroFS opens Unix-domain sockets under its runtime directory, and a deeply nested temporary path can prevent the socket from being created.
