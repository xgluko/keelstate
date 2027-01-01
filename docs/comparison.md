# How Keelstate compares

Keelstate is disaster recovery for the working directories of AI agents: files, SQLite databases and git trees. In production it runs in copy-only replication mode. Agents keep writing to local folders, and the sync daemon in [`fleet/`](https://github.com/xgluko/keelstate/tree/main/fleet/) copies changed datasets into independent ZeroFS volumes on Cloudflare R2. A standby host can take a dataset over in seconds, with epoch fencing and verification.

Comparisons use vendor documentation as of December 2026 and our own measurements for Keelstate. Vendor figures are vendor claims.

## Where Keelstate is strong

- **Writable takeover of a verified dataset in seconds:** 6.3 s to ready, 18.6 s with full verification of 2,143 files and a SQLite database.
  - Backup tools such as restic, Kopia and Borg restore or mount snapshots read-only before an agent can use them.
  - Temporal Cloud HA documents a 20-minute RTO for managed failover.
  - ZeroFS HA crash failover has a floor of at least 11 s before the writer opens and clients reconnect.
- **Single-writer ownership enforced by conditional writes in the bucket, with no separate lock service.** etcd, Consul and ZooKeeper need 3–5 always-on nodes. Backup and sync tools have only advisory locks or conflict copies.
- **Covers an agent's whole directory, including SQLite and git trees, without changing the agent.** SQLite replicators cover databases only. Agent frameworks persist only their own state. Durable Objects, Rivet and Temporal require rewriting the agent.
- **Projected $0/month for 35 datasets on the Cloudflare R2 free tier.** Idle volumes are unmounted, and nothing mounted means close to zero requests. An idle patched volume used 16.0 Class B requests per minute, against 96.1 for stock ZeroFS. 35 stock ZeroFS volumes mounted continuously would cost about $49/month above the free tier, or about $5–6/month with the patched build.
- **Crash drills: 5/5 `SIGKILL` rounds right after a flush, and 20/20 `synchronous=FULL` SQLite commits on a live mount surviving `kill -9` of ZeroFS, with no corruption.** Failback stages the standby's changes separately, merge-back is a dry run by default, and resuming replication after a pull-back requires `--confirm-merged`.
- **Standbys do not have to be always on or reachable from the primary.** Object storage is the meeting point. Takeover ran on a second Linux machine and on rootless WSL2. ZeroFS HA needs exactly two participants with a reachable peer.

## Comparison by category

| Alternative | What it does well | Where Keelstate differs |
|---|---|---|
| Backup tools (restic, Kopia, Borg) | Encrypted, deduplicated snapshots and point-in-time history | A snapshot has to be restored before use, and there is no single-writer fencing. Keelstate gives the standby a writable, verified copy. Backup tools keep multi-point history; Keelstate keeps one rollback generation. |
| File sync (rclone bisync, Syncthing) | Simple copying between locations | No ownership protocol across hosts; conflicts become conflict copies or last-writer wins. Keelstate fences a stale writer through the bucket. |
| SQLite replicators (Litestream, LiteFS, rqlite, Turso) | Low RPO for SQLite; Litestream offers point-in-time restore | Databases only. Keelstate covers the whole directory, but its replication-mode RPO is minutes, while Litestream's default sync interval is 1 s. |
| Object-storage filesystems (ZeroFS standalone, JuiceFS, Mountpoint for S3, rclone mount) | POSIX access to objects | ZeroFS alone has no standby coordination across hosts. JuiceFS needs an external metadata database for multi-host use. Keelstate adds epoch ownership, verified takeover, budgets and fleet tooling on top of ZeroFS. |
| ZeroFS HA (two-node) | Automatic failover; acknowledged writes survive loss of one node while the pair is connected | Exactly two participants and an always-on peer, and volumes stay mounted. Keelstate manages many independent datasets (35 in production) at a projected $0/month, but failover is operator-initiated and RPO is minutes. |
| Lock services (etcd, Consul, ZooKeeper) | Distributed leases with liveness | Need a quorum of 3–5 nodes. Keelstate uses conditional writes in the bucket and has no built-in liveness detection. |
| Durable execution and platforms (Temporal, Restate, DBOS, Durable Objects, Rivet, E2B, Modal) | Automatic recovery and strong durability inside the platform | Usually require rewriting the agent or adopting the platform. Keelstate works with unchanged agents whose state is files. |

## Where Keelstate is behind today

- **RPO.** Replication mode can lose changes made since the last sync: usually up to about 5 minutes, and longer under budget backoff. Litestream, ZeroFS HA and Durable Objects offer a lower RPO for their workloads.
- **Automation.** Failover is started by an operator and does not restart agent processes on the standby. The primary watcher only alerts.
- **History.** Only one rollback generation is kept. Litestream, restic, Kopia and Durable Objects keep multi-point history.
- **Live-mount latency.** A SQLite WAL commit with `synchronous=FULL` took 681.5 ms p50 on a live ZeroFS mount over R2, against 0.12 ms p50 on local disk. Production therefore replicates from local folders.
- **Stale reads.** A writer that lost ownership can serve cached reads until its next manifest poll.

## When not to use Keelstate

- You need an RPO of seconds for a SQLite database. Use a SQLite replicator such as Litestream.
- You need automatic failover between two always-on nodes for one volume. Consider ZeroFS HA.
- You need point-in-time history today. Use a backup tool alongside Keelstate.
- Your agents run as platform workloads and can use the platform's own durable storage.
