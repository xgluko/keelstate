# Architecture

## Goals

1. Agent state survives the loss of the host that runs the agent.
2. Exactly one host can write a dataset at any time, enforced by the object store rather than by host-to-host coordination.
3. Takeover takes seconds, not minutes.
4. Request costs stay within the free tier of the object store for a fleet of dozens of agents.

## Components

```mermaid
flowchart TB
  subgraph Host
    AG["Agent process or sync daemon"] --> MP["Mount point (POSIX directory)"]
    MP --> Z["ZeroFS server (FUSE)"]
    CTL["keelstate"] -- "start / flush / stop" --> Z
    CTL -- "watchdog, admission, budget" --> WD["per-mount watchdog"]
    LIB1["lib/s3_epoch.py"] --- CTL
    LIB2["lib/r2_usage.py"] --- CTL
  end
  Z -- "segments, SSTs, manifests" --> B[("Bucket")]
  LIB1 -- "conditional PUT/GET of owner record" --> B
```

- **ZeroFS 2.3.7** exposes a POSIX filesystem over S3. Files are split into extents and stored as encrypted, compressed immutable segments; metadata lives in SlateDB. Keelstate runs ZeroFS as a separate process and does not link against it.
- **keelstate** is the coordinator. It decides who may write, mounts the dataset, performs durability barriers and tracks request budgets.
- **bot-ws** manages the ZeroFS processes and FUSE mounts: runtime directories on tmpfs for secret-bearing configuration, file locks, watchdogs that detect dead servers, and cleanup of stale mounts.
- **s3_epoch.py** is a small SigV4 client that uses conditional writes (`If-Match`, `If-None-Match`) to update the ownership record atomically.
- **r2_usage.py** keeps a per-host monthly ledger of Class A and Class B operations and evaluates warning and hard limits.

## Dataset layout in the bucket

Under `<prefix>/<dataset>/` ZeroFS stores its own objects (encrypted segments, SSTs and manifests; the SlateDB WAL is disabled). Outside the dataset prefix, at `<prefix>/_grail_meta/<dataset>/owner.json`, Keelstate keeps an ownership record with:

- `epoch`: monotonically increasing integer, advanced on every takeover;
- `owner`: the `host_id` of the current writer;
- `generation`: advanced on `promote` and on each `flush` (unless `--skip-owner-update` is passed), used to confirm durability.

## Epoch protocol

```mermaid
sequenceDiagram
  participant A as Host A (old owner, epoch 7)
  participant S as Bucket
  participant B as Host B (standby)
  B->>S: GET owner record (epoch 7, owner A)
  B->>S: PUT owner record (epoch 8, owner B) If-Match etag
  S-->>B: 200 (or 412 if someone else won the race)
  B->>S: open ZeroFS read-write, mount
  Note over B: dataset ready
  A->>S: flush: check owner record
  S-->>A: owner is B, epoch 8
  A-->>A: refuse, rc=4 fenced (or rc=6 not_mounted)
```

1. `promote` reads the ownership record and writes it back with `epoch + 1` and its own `host_id`, conditional on the ETag it read. If another host raced it, the conditional write fails with 412 and `promote` does not become the writer. `--expect-epoch N` makes a planned takeover fail if the epoch is not the expected one.
2. The new owner mounts ZeroFS read-write. ZeroFS itself also detects a writer that was replaced, through its manifest checks.
3. `flush` is the durability barrier: it flushes ZeroFS to the bucket, re-checks ownership and confirms the generation. A stale writer gets `rc=4` (`fenced`). In one measured direction the stale writer's ZeroFS process had already been stopped by its watchdog, and the flush returned `rc=6` (`not_mounted`). Callers must treat both as loss of ownership.
4. `promote --reuse-if-owner` reuses a healthy local mount when the bucket still confirms this host as owner, which costs no Class A writes.

## Sync profiles

| Profile | Behaviour | Use |
|---|---|---|
| `default` | Durable `fsync`, background flush every 10 s | Standby hosts and any host where agents write directly to the volume |
| `mirror` | `fsync` ignored, background flush every 300 s; durability comes from an explicit `keelstate flush` at the end of each copy cycle | Copy-only replication daemon on the primary, where the local folder remains the source |

`mirror` is only safe for copy volumes whose writer always calls `flush`.

## Cost controls

Object stores charge per request class. The main costs are:

- **Startup sweeps.** Stock ZeroFS lists every segment shard at startup (256 LIST requests). The optional patch replaces this with a paginated single sweep (measured 2 LIST requests for 1,250 segments) and lengthens sweep and GC intervals.
- **Idle polling.** A mounted idle volume polls manifests and compactors. Measured idle reads: about 96 Class B per minute on stock ZeroFS, about 16 per minute on the patched build over a 61-minute run.
- **Hot mounts.** `keelstate` enforces a per-host mount cap (`admission.max_mounts`) and can unmount idle volumes (`idle_unmount_secs`). In the reference deployment, the replication daemon (`fleet/keelstate-watch-sync.py`) keeps at most `--max-hot-mounts` volumes mounted (2 in production) and unmounts volumes idle for 600 s. Before mounting, it compares a fingerprint of the local files and skips the mount if nothing changed.
- **Budgets.** The ledger tracks Class A and Class B per host and enforces warning and hard limits on monthly Class A operations. At the hard limit, `keelstate promote` refuses new mounts (`rc=7`) and the watchdog flushes and unmounts active volumes. Class B is metered, not hard-capped.

The patch is opt-in (`keelstate promote --cost-tuning`) and needs the patched binary, which `scripts/install-keelstate.sh --build-patched-zerofs` builds from pinned upstream source (requires a Rust toolchain). Patched and stock ZeroFS read and write the same format; a standby on stock ZeroFS successfully took over a dataset last written by the patched build.

## Deployment modes

- **Replication mode (production).** Agents write to their local folders. A daemon copies changed files into each dataset's volume, flushes, and records a receipt with checksums. On failover the standby mounts the volume, verifies every file against the receipt and runs `PRAGMA integrity_check` on SQLite databases.
- **Direct-mount mode (experimental).** The agent works directly on the mounted volume, so acknowledged writes are durable in the bucket after `flush`. This removes the replication lag but keeps volumes mounted, which costs idle reads unless idle volumes are unmounted.

## Trust and secrets

Data in the bucket is encrypted by ZeroFS with a per-dataset password. Bucket credentials and the password are supplied through environment variables or a secret manager; they are written only to tmpfs runtime files and are never printed. See [SECURITY.md](https://github.com/xgluko/keelstate/blob/main/SECURITY.md).
