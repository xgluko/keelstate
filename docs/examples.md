# Examples & Upgrade Guide

All commands below match Keelstate `v0.1.2` (`keelstate` / `grailctl`) and were verified on a clean Linux x86-64 install against stock ZeroFS 2.3.7.

## 1. Two-host takeover and failback

On **host-a** (initial owner):

```bash
export GRAIL_R2_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export GRAIL_R2_BUCKET="<BUCKET>"
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY>"
export ZEROFS_PASSWORD="<DATASET_ENCRYPTION_PASSWORD>"

cat > host-a.json <<'JSON'
{"schema_version": 1, "host_id": "host-a", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config host-a.json --dataset my-agent --json
keelstate promote   --config host-a.json --dataset my-agent --json
# Write state under the returned data_path, then flush before planned handover:
keelstate flush     --config host-a.json --dataset my-agent --json
keelstate unmount   --config host-a.json --dataset my-agent --json
```

On **host-b** (standby taking over — running `preflight` ahead of time warms the local `0600` tmpfs password-session proof so standby failover avoids repeating PBKDF2-600k):

```bash
cat > host-b.json <<'JSON'
{"schema_version": 1, "host_id": "host-b", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config host-b.json --dataset my-agent --json
keelstate promote   --config host-b.json --dataset my-agent --json
keelstate status    --config host-b.json --dataset my-agent --json
```

To fail back to **host-a**, flush and unmount on **host-b**, then run `keelstate promote --config host-a.json --dataset my-agent --json` on **host-a**.

## 2. Experimental PITR (enable, snapshot, history, restore)

Point-in-Time Recovery (PITR) is **experimental, off by default, and restore-to-path only**. Datasets that leave PITR disabled incur **zero** extra S3 requests.

Requirements for PITR: Python package `cryptography>=51.0.1` installed and a 32-byte base64url `GRAIL_MASTER_KEY` (store it safely outside the bucket — without it, snapshots cannot be decrypted).

```bash
export GRAIL_MASTER_KEY="$(python3 -c 'import os, base64; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')"

cat > keelstate-pitr.json <<'JSON'
{
  "schema_version": 1,
  "host_id": "host-a",
  "r2": {"prefix": "keelstate/v1", "region": "auto"},
  "datasets": [
    {
      "id": "my-agent",
      "pitr_enabled": true
    }
  ]
}
JSON
```

Set the JSON boolean `pitr_enabled` on each dataset. A dataset-level `pitr` key, or a top-level `pitr` or `pitr_enabled` key, is ignored and causes a warning on stderr; it does not enable PITR.

Promote, write state, take an encrypted CoW snapshot, inspect history, and restore to a **new** directory path:

```bash
# 1. Promote and capture data_path
DATA_PATH=$(keelstate promote --config keelstate-pitr.json --dataset my-agent --json   | python3 -c 'import json, sys; print(json.load(sys.stdin)["data_path"])')

# 2. Write state and flush to S3
echo "v1-agent-memory" > "$DATA_PATH/state.txt"
keelstate flush --config keelstate-pitr.json --dataset my-agent --json

# 3. Take an encrypted PITR snapshot (returns uberblock.txg, e.g. 1)
keelstate history snapshot --config keelstate-pitr.json --dataset my-agent --source "$DATA_PATH" --json

# 4. List recorded Uberblocks and run read-only ring health check
keelstate history list --config keelstate-pitr.json --dataset my-agent --json
keelstate pitr-check --config keelstate-pitr.json --dataset my-agent --confirm 1 --interval 0 --json

# 5. Restore snapshot txg:1 to a new (non-existent) target directory
keelstate history restore   --config keelstate-pitr.json   --dataset my-agent   --at txg:1   --to /tmp/my-agent-restored   --json

cat /tmp/my-agent-restored/state.txt
# v1-agent-memory
```

You can also pass an ISO-8601 UTC timestamp to `--at` (for example `--at 2027-01-01T17:15:45Z`) or add `--verify-only` / `--dry-run` to validate a snapshot before restoring. To enforce retention and reclaim unreferenced packs, run:

```bash
keelstate history prune --config keelstate-pitr.json --dataset my-agent --json
```

## 3. Upgrading from `v0.1.1` to `v0.1.2`

1. **Flush and unmount all volumes on every host before upgrading** (mandatory, especially in experimental lease mode `fencing_poll_secs > 0`, so no `v0.1.1` writer or watchdog remains active):
   ```bash
   keelstate flush   --config keelstate.json --dataset <DATASET> --json
   keelstate unmount --config keelstate.json --dataset <DATASET> --json
   ```
2. **Install `v0.1.2`** (ships stock ZeroFS 2.3.7 only; ZeroFS C7 is deferred to `0.1.3`):
   ```bash
   git fetch --tags && git checkout v0.1.2
   scripts/install-keelstate.sh
   ```
3. **Promote on the active host:**
   ```bash
   keelstate preflight --config keelstate.json --dataset <DATASET> --json
   keelstate promote   --config keelstate.json --dataset <DATASET> --json
   ```
   - On the first `v0.1.2` takeover of a `v0.1.1` dataset, `promote` upgrades the `owner.json` password verifier from legacy HMAC to PBKDF2-HMAC-SHA256 (600,000 iterations, SEC-03) and performs a one-time `GET ring.json` probe to cache `pitr_ring` participation (subsequent `v0.1.2+` handovers incur zero extra S3 requests when PITR is off).
   - **Legacy PITR datasets:** For each dataset that used PITR on `v0.1.1`, run a one-time `keelstate promote` with `"pitr_enabled": true` for that dataset after upgrading so its `pitr_ring` coordination marker is published in `owner.json`.

## 4. Rolling back from `v0.1.2` to `v0.1.1`

> **Do not roll PITR datasets back to `v0.1.1`.** `v0.1.1` does not implement `R-01..R-04` ring fencing or `pitr_ring` handover coordination.

For **non-PITR** datasets only:

1. **Stop active workloads, flush, and unmount** on every host.
2. **Merge usage journals on every host while still on `v0.1.2`:**
   ```bash
   keelstate usage --config keelstate.json --json
   ```
   `v0.1.1` does not read the separate `r2_usage.spill.jsonl` journals introduced in `v0.1.2`; running `usage` (or `status`) merges pending counts into `r2_usage.json` before downgrading.
3. **Reinstall `v0.1.1`** and run `keelstate promote`.
4. **Security caveat (SEC-03):** Promoting a dataset on `v0.1.1` overwrites `owner.json` with the weaker legacy v1 HMAC password verifier. Re-upgrading to `v0.1.2` and promoting restores PBKDF2-600k.
