# Quick start

All commands below were verified on a clean Linux x86-64 install with an isolated `HOME` directory and stock ZeroFS 2.3.7.

## Local takeover demo

The demo exercises promotion, writes, takeover, stale-writer fencing and failback against a temporary local S3-compatible server. It does not need cloud credentials.

Requirements: Linux x86-64, Python 3.11+, `/dev/fuse`, `fusermount3`, and `rclone` with `serve s3` support. Have `rclone` on `PATH` or in `$HOME/bin`; alternatively set `RCLONE_BIN` to its path. `rclone` is not installed by the installer and is not part of a default Ubuntu install. The Ubuntu 24.04 package is rclone 1.60, which lacks the `serve s3` command the demo uses, so install a current release without sudo: `mkdir -p "$HOME/bin" && curl -fsSL https://downloads.rclone.org/rclone-current-linux-amd64.zip -o /tmp/rclone.zip && unzip -q -o /tmp/rclone.zip -d /tmp && cp /tmp/rclone-*-linux-amd64/rclone "$HOME/bin/"`. The demo finds `rclone` on `PATH` (the commands above put `$HOME/bin` there) or in `$HOME/.local/bin`; otherwise set `RCLONE_BIN`. A short temporary path (`TMPDIR=/tmp`) is needed because ZeroFS opens Unix-domain sockets under its runtime directory.

```bash
git clone https://github.com/xgluko/keelstate.git
cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh
demo/takeover-failback-demo.sh --fast
```

The installer verifies the pinned stock ZeroFS 2.3.7 binary against its SHA-256 checksum (use `--local-zerofs /path/to/zerofs` if you already have a verified ZeroFS 2.3.7 binary locally). The demo starts `rclone serve s3` on a local port, uses demo-only credentials, and prints `DEMO PASS` when failback preserves the data and the old writer is fenced. For rclone outside the listed paths, use `RCLONE_BIN=/path/to/rclone`.

## Use an S3-compatible bucket

Requirements: Linux x86-64, Python 3.11+, `/dev/fuse`, `fusermount3`, and an S3-compatible bucket that supports conditional writes (`If-Match` and `If-None-Match`).

For a Cloudflare R2 bucket, use `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`. If the bucket is in the EU jurisdiction, set `GRAIL_R2_ENDPOINT` (or `r2.endpoint` in the configuration) to `https://<ACCOUNT_ID>.eu.r2.cloudflarestorage.com`.

```bash
git clone https://github.com/xgluko/keelstate.git
cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh

export GRAIL_R2_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export GRAIL_R2_BUCKET="<BUCKET>"
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY>"
export ZEROFS_PASSWORD="<DATASET_ENCRYPTION_PASSWORD>"

cat > keelstate.json <<'JSON'
{"schema_version": 1, "host_id": "host-a", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config keelstate.json --dataset my-agent --json
keelstate promote --config keelstate.json --dataset my-agent --json
# Read and write files under the data_path returned by promote.
keelstate status --config keelstate.json --dataset my-agent --json
keelstate flush --config keelstate.json --dataset my-agent --json
keelstate unmount --config keelstate.json --dataset my-agent --json
```

The encryption password must be at least 8 characters and must not contain `$`. Credentials are read from the environment; optional `pass://` password references are supported through `--env-file`. Keep the bucket name, endpoint and credentials consistent with the access policy for the bucket.

## Next steps

- See [Examples & Upgrade Guide](examples.md) for two-host takeover/failback, experimental PITR (`history snapshot`, `list`, `restore`, `pitr-check`), and `v0.1.1 → v0.1.2` upgrade/rollback procedures.
- See [Failover Runbook](failover-runbook.md#after-a-host-restart-or-replacement) for restarting datasets after a host restart, and [Orphan segment sweeper](orphan-sweeper.md) for the optional cleanup command on `main` (planned for 0.1.3).
- See [Troubleshooting](troubleshooting.md) for exit codes (`2–10`), FUSE guard modes, PITR diagnostics, and common setup failures.
