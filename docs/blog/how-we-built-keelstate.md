# How we built Keelstate

*Facts are taken from the public repository [xgluko/keelstate](https://github.com/xgluko/keelstate) (README, `docs/`) and from the failover drill recorded on 31 December 2026.*

Keelstate is durable, encrypted state for AI agents, with one fenced writer and verified takeover in seconds. It keeps an agent's working directory — ordinary files, SQLite databases, and git trees — copied into an encrypted ZeroFS volume on S3-compatible object storage, and it lets a standby host take that dataset over without a separate lock service. This note describes the problem we were solving, the design we landed on, the drill we ran against copies of real agent datasets, the measurements we have, and the limits we are not hiding.

## The problem

An AI agent's useful state is rarely one database. It is a directory: notes, configuration, SQLite files, sometimes a git checkout, and whatever the agent wrote while it was working. If the machine that runs the agent disappears, that directory disappears with it unless something else has a copy that another machine can open and write.

The usual answers each miss part of that shape. A backup tool such as restic keeps encrypted snapshots, but it does not decide which host may keep writing. A SQLite replicator such as Litestream covers SQLite databases, not the rest of the directory. JuiceFS gives POSIX access to objects, and `rclone mount` presents a remote as files, but neither adds a single-writer rule and a verified takeover for a fleet of agents.

We wanted four properties at once, and they are the goals written in the architecture document:

1. Agent state survives the loss of the host that runs the agent.
2. Exactly one host can write a dataset at any time, enforced by the object store rather than by host-to-host coordination.
3. Takeover takes seconds, not minutes.
4. Request costs stay within the free tier of the object store for a fleet of dozens of agents.

Keelstate v0.1.0 is the result of building toward those goals. It is open source under the MIT license. ZeroFS, which it runs as a separate process, is AGPL-3.0, and so is the optional cost-tuning patch in `patches/`.

## Architecture

In production Keelstate runs in replication mode. Agents keep writing to local folders. A sync daemon copies changed datasets into independent ZeroFS volumes on Cloudflare R2. The local folder remains the source of truth for the agent. The volume in the bucket is the copy a standby can mount.

The pieces stay separate. **ZeroFS 2.3.7** exposes a POSIX filesystem over S3: files become encrypted, compressed immutable segments, and metadata lives in SlateDB. Keelstate starts it as a separate process and does not link against it. **`keelstate`**, also available as `grailctl`, decides who may write, mounts the dataset, runs durability barriers, and tracks request budgets. **`bot-ws`** manages the ZeroFS processes and FUSE mounts. **`lib/s3_epoch.py`** updates the ownership record with conditional writes. **`lib/r2_usage.py`** keeps the monthly Class A and Class B ledger.

Each dataset has its own volume. Under `<prefix>/<dataset>/` ZeroFS stores its own objects. Outside that prefix, at `<prefix>/_grail_meta/<dataset>/owner.json`, Keelstate keeps the ownership record:

- `epoch`, a monotonically increasing integer, advanced on every takeover;
- `owner`, the `host_id` of the current writer;
- `generation`, advanced on `promote` and on each `flush` unless `--skip-owner-update` is passed, and used to confirm durability.

Data in the bucket is encrypted by ZeroFS with a per-dataset password. Bucket credentials and the password come from environment variables or a secret manager. They are written only to tmpfs runtime files and are never printed.

Direct-mount mode is experimental: the agent works on the mounted volume, which removes replication lag but keeps the volume issuing idle reads. A canary pilot measured a SQLite WAL commit with `synchronous=FULL` at 681.5 ms p50 on a live ZeroFS mount over R2, against 0.12 ms p50 on local disk. That is why production replicates from local folders.

The `default` sync profile uses durable `fsync` and a background flush every 10 seconds. The `mirror` profile ignores `fsync`, flushes every 300 seconds, and is safe only for copy volumes whose writer always calls `flush`.

## Fencing with conditional writes

The ownership rule is a compare-and-swap on one object.

A standby that wants to become the writer reads `owner.json` and writes it back with `epoch + 1` and its own `host_id`, conditional on the ETag it read (`If-Match`). If another host won the race, the conditional write fails with HTTP 412, and the loser does not become the writer. `--expect-epoch N` makes a planned takeover fail if the epoch is not the one the operator expected. 

After the conditional write succeeds, the new owner opens ZeroFS read-write and mounts the dataset. ZeroFS itself also detects a writer that was replaced, through its manifest checks.

`flush` is the durability barrier. It flushes ZeroFS to the bucket, re-checks ownership, and confirms the generation. A stale writer is refused with exit code 4 (`fenced`). In one measured direction the stale writer's ZeroFS process had already been stopped by its watchdog, and the flush returned exit code 6 (`not_mounted`) instead. Callers have to treat both as loss of ownership. The stale write was not published in that case, but the exit code was not 4.

`promote --reuse-if-owner` reuses a healthy local mount when the bucket still confirms that this host is the owner. That path costs no Class A writes.

This design needs no etcd, Consul, or ZooKeeper quorum. The bucket is the meeting point. The cost of that choice is that Keelstate has no built-in liveness detection: failover is started by an operator or by a script the operator runs. A primary watcher can alert. It does not take over by itself.

Fencing is not instantaneous for reads. An idle stale writer can keep serving cached reads until its next manifest poll. In a measurement with the manifest poll at 30 seconds and n = 2, the last successful read happened 25.42 s and 25.01 s after takeover began, and the first failed read came at 26.58 s and 25.51 s. An experimental lease poll, `fencing_poll_secs`, can shorten that window. It is off by default (`fencing_poll_secs=0`), and the known-issues page lists races that apply only when it is enabled.

## The takeover drill

On 31 December 2026, from 18:46 to 19:33 MSK, we ran a failover drill on copies of real bot datasets. The engine under test on the primary box and on the igluko standby was m8-final, commit `a3e0b13`. Production was not modified: volumes in the working bucket, owners and epochs of production datasets, and the sync daemon were left alone. The production health check before and after reported ok, 36 datasets, and no alerts.

Three copies were taken by reading live folders, with the same source list, filters, and SQLite online backup that production sync uses:

| Drill dataset | Shape | Size of the copy |
|---|---|---|
| `drill-edu` | small, with SQLite | 4 files, 70 KB |
| `drill-harness` | many small files, with SQLite | 2,147 files, 20.7 MB |
| `drill-bloodcrave` | large | 1,596 files, 352 MB |

These copies are the bot data as it stood at 18:46. The bots themselves were not moved onto the volumes.

Each chain was: primary box, then the igluko standby, then the hermes-wsl standby, then back to the box. There were four runs per dataset, twelve chains in total. All runs used a test bucket, prefix `drill-20261231/`, the `default` profile, rootless mounts, and stock ZeroFS 2.3.7.

In each chain the box seeded the volume and recorded a tree SHA-256. igluko then promoted while the box stayed mounted, an emergency takeover, and verified the tree and SQLite. The box, now the old writer, tried to `flush` and was expected to get exit code 4. hermes-wsl then promoted and verified, and igluko's `flush` was expected to get exit code 4. Finally hermes unmounted cleanly and the box promoted again and compared the tree.

Takeover time is measured on the standby, from the start of `promote` to the first successful read. On igluko, secrets are loaded before the timer starts. On hermes, the secrets broker is called inside `promote`, so that time is included.

### What the numbers say

From `drill-results.json`, takeover onto igluko (`igluko_takeover_s`) had median **7.18 s** and maximum **8.84 s** across 12 runs. The engine's own ready time (`igluko_ready_s`) had median 5.28 s. The second hop, igluko to hermes-wsl, had median **42.3 s** and maximum **47.2 s** across the 11 successful hermes takeovers. The drill notes say the engine on hermes reported readiness in 24–28 s; the rest is the secrets broker (about 5 s) and a cold open through WSL. Return to the box had median **9.91 s** and maximum **10.96 s** across 12 runs.

| Dataset | Run | igluko takeover, s | hermes takeover, s | failback, s | Tree SHA-256 matched (igluko / hermes / failback) |
|---|---:|---:|---:|---:|---|
| drill-edu | 1 | 7.00 | 38.46 | 7.83 | yes / yes / yes |
| drill-harness | 1 | 7.57 | 41.63 | 9.49 | yes / yes / yes |
| drill-bloodcrave | 1 | 8.84 | 40.07 | 9.64 | yes / yes / yes |
| drill-edu | 2 | 6.84 | 39.86 | 8.23 | yes / yes / yes |
| drill-harness | 2 | 7.02 | 43.38 | 10.18 | yes / yes / yes |
| drill-bloodcrave | 2 | 6.84 | 42.34 | 8.28 | yes / yes / yes |
| drill-edu | 3 | 7.19 | 42.09 | 8.83 | yes / yes / yes |
| drill-harness | 3 | 7.20 | 47.00 | 10.96 | yes / yes / yes |
| drill-bloodcrave | 3 | 6.95 | failed, rc=6 | 10.26 | yes / — / yes, against the tree igluko left |
| drill-edu | 4 | 7.18 | 43.56 | 10.59 | yes / yes / yes |
| drill-harness | 4 | 8.65 | 47.25 | 10.38 | yes / yes / yes |
| drill-bloodcrave | 4 | 8.54 | 46.87 | 10.44 | yes / yes / yes |

The trees matched by SHA-256 on every successful hop: 12/12 on igluko, 11/11 on hermes, and 12/12 after the return. SQLite `integrity_check` was `ok` wherever it was recorded for a successful hop.

The old writer was fenced every time it was checked. After igluko took over, `flush` on the box returned exit code 4 in 12/12 runs. After the hermes promotion attempt, `flush` on igluko returned exit code 4 in 12/12 runs, including the failed hermes mount. A stale write did not land in the volume.

There was one failure. In run 3 of the large dataset, hermes did not mount the volume: `promote` returned exit code 6, `mount_failed`, because ZeroFS did not open the database within the allotted time. The epoch had already advanced. The data was not lost: the return to the box produced a tree identical to the one igluko had left.

Two caveats belong with these numbers. hermes-wsl ran engine `f46765f`, not m8-final, because the Hermes secrets broker only allows the installed wrapper. The m8-final copy on hermes was present and was not used. And the drill config on the box lowered the memory admission floor (`mem_floor_mib` 2048, `safety_reserve_mib` 512), because the default floor refused `promote` with exit code 7 on a shared box that was already using a lot of memory. The production config was not changed.

The drill's own request counters, including volume creation and checks, were 3,237 Class A, 18,063 Class B, and 268 deletes across the three hosts. The drill report compares the Class A count with about 0.3% of the monthly free Class A allowance of 1,000,000. After the drill, the test prefix was deleted: 257 objects, 0 left, 0 errors.

An earlier planned takeover, recorded in `docs/benchmarks.md` at 02:44 UTC on 31 December 2026, took over a shared dataset on a standby with stock ZeroFS. The volume was ready after 6.29 s. Takeover with full verification took 18.6 s and moved epoch 17 to 18. Verification covered 2,143 files and 1 SQLite database, with 0 errors. Failback on the standby (flush and unmount) took 3.9 s. Pull-back on the primary took 11.3 s and made the primary the owner again at epoch 19. No data loss was found. One SQLite database differed byte for byte from the live copy, but the table contents matched and both copies passed the integrity check.

## Benchmarks and cost

The request-cost measurements in `docs/benchmarks.md` were made on live Cloudflare R2 on 30–31 December 2026. A local SigV4 proxy classified each request on the wire. Three configurations were compared: a previous engine revision with stock ZeroFS 2.3.7, the current engine with stock ZeroFS, and the current engine with the optional cost-tuning patch.

A warm cycle writes, waits 12 seconds, and flushes on a volume that is already mounted. A cold cycle promotes, writes, flushes, and unmounts. With n = 10 per configuration:

| | baseline | engine | engine + patch |
|---|---|---|---|
| First init + sweep, Class A (LIST) | 282 (263) | 282 (263) | 26 (7) |
| Warm cycle, Class A, median / mean | 7.5 / 7.9 | 5.5 / 6.6 | 4.0 / 5.8 |
| Warm cycle, Class B, median | 32 | 27.5 | 8 |
| Cold cycle, Class A, median / mean | 27.5 / 28.3 | 27.5 / 29.6 | 23.0 / 23.3 |
| Idle 310 s, Class B (per minute) | 496 (96.0) | 514 (99.5) | 188 (36.4) |

Warm-cycle Class A fell 47% from baseline to engine plus patch. Cold-cycle Class A fell 16%. The engine alone, on stock ZeroFS, improves warm cycles but not cold ones.

A one-hour idle run, 61 minutes with no writes, compared stock and patched ZeroFS. Stock used 0.131 Class A per minute and 96.1 Class B per minute. Patched used 0 Class A per minute and 16.0 Class B per minute. With no volume mounted, production traffic was 0 Class A and 0 Class B over a 10-minute window.

At startup, with 1,250 segments spread over all 256 shards, stock ZeroFS issued 256 LIST requests on `segments/`. The patched build issued 2 LIST requests and reached the same 1,250 objects.

Crash recovery was checked with SIGKILL after flush, 5 rounds, on engine plus patch. After each kill the volume was remounted, and the SHA-256 of every previously written file matched, 5/5. Each round cost 17–23 Class A.

Cloudflare R2's free monthly allowance is 1,000,000 Class A operations, 10,000,000 Class B operations, and 10 GB of storage. The cost model in the benchmarks document projects $0/month for 35 datasets in replication mode under the scenarios it lists. Those projections assume the observed mix of active and idle datasets, and the samples are small. Direct-mount is different: 35 stock ZeroFS volumes mounted continuously are estimated at about $49/month above the free tier, or about $5–6/month with the patched build. The patched build is not required to stay inside the free tier in replication mode. It adds headroom.

The production fleet described in that document is 35 datasets and 3.15 GB, in replication mode. The drill report's health check later the same day says 36 datasets and 3.155 GB. We cite both as recorded rather than forcing them to one number.

Cost controls include a per-host mount cap, idle unmounts, and a monthly Class A ledger. At the hard limit, `promote` refuses new mounts with exit code 7. Class B is metered, not hard-capped. The production replication daemon keeps at most 2 volumes mounted and unmounts volumes idle for 600 seconds, and it skips a mount when the local fingerprint has not changed.

## Comparison with Litestream, JuiceFS, rclone mount, and restic

This comparison uses public documentation. It is not a benchmark of those tools.

**Litestream** ([how it works](https://litestream.io/how-it-works/), [S3 guide](https://litestream.io/guides/s3/)) is a streaming replication tool for SQLite. It runs as a separate background process and copies write-ahead log pages to a replica, which can be S3. It can restore a database, including to a point in time. It is the better fit when the state that matters is one SQLite database and the recovery point should be seconds. Keelstate's comparison page says Litestream's default sync interval is 1 second, while Keelstate's replication-mode recovery point is usually up to about 5 minutes, and longer under budget backoff. Litestream does not replicate the rest of an agent's directory, and it is not a single-writer protocol for a whole workspace.

**JuiceFS** ([introduction](https://juicefs.com/docs/community/introduction/)) is an open-source distributed filesystem, Apache License 2.0. It splits files into chunks in object storage and keeps metadata in a separate database such as Redis, MySQL, TiKV, or SQLite. It is POSIX compatible and is designed so that one filesystem can be mounted on many servers with concurrent reads and writes. That is a different goal from Keelstate's: shared access, not one fenced writer per dataset. Multi-host JuiceFS depends on that external metadata store. Keelstate puts ownership in the bucket itself, as `owner.json`, and uses ZeroFS for the POSIX volume.

**rclone mount** ([documentation](https://rclone.org/commands/rclone_mount/)) mounts a remote, including S3-compatible storage, as a local filesystem through FUSE. It is a way to read and write objects as files. It does not record an epoch, fence a previous writer, or verify a takeover. `rclone bisync` copies between locations; the Keelstate comparison page notes that file-sync tools do not provide an ownership protocol across hosts, and conflicts become conflict copies or last-writer-wins.

**restic** ([documentation](https://restic.readthedocs.io/en/stable/)) stores encrypted, deduplicated snapshots in backends that include S3-compatible storage, and restores them later, including by mounting a snapshot. It keeps multi-point history, which Keelstate v0.1.1 does not offer as a released default: point-in-time history is experimental and off by default, and the comparison page says the released behavior keeps one rollback generation. restic does not hand a standby a writable volume with an epoch fence. If point-in-time history is required today, the comparison page's advice is to use a backup tool alongside Keelstate.

Keelstate does not replace these tools at their own jobs. It coordinates ZeroFS for agent directories: copy the directory, keep one writer, and let a standby mount a verified copy.

## Honest limitations

These are the limits stated in the repository, plus the ones the drill exposed.

- **Recovery point.** In replication mode, changes since the last sync can be lost. The comparison page says this is usually up to about 5 minutes, and longer under budget backoff.
- **Failover is manual.** An operator starts it. Agent processes are not restarted on the standby. The primary watcher only alerts.
- **History.** v0.1.1 keeps one rollback generation as the released behavior. Point-in-time history (`keelstate history`) is experimental, off by default, and restore-to-path only. The known-issues page says snapshots can drop out of history under a concurrent or delayed handover of more than 30 seconds, and that PITR should not be the only backup. Several handover races remain open in v0.1.1; fixes are planned for v0.1.2.
- **Stale reads.** A writer that lost ownership can serve cached reads for about 25 seconds in the n = 2 measurement above.
- **Stale-writer exit code.** A stale flush usually returns 4. In one measured direction it returned 6, because the watchdog had already stopped ZeroFS. Both mean the writer lost ownership.
- **Live-mount latency.** Direct writes to a ZeroFS mount over R2 are much slower than local disk for durable SQLite commits, as measured above. That is why production uses replication mode.
- **Known fencing edge cases.** The known-issues page lists residual P2 cases, including a displaced predecessor that is not recognised on failback in some lost-response sequences, and a narrow race around a stopped promoter. For the displaced-predecessor case, it says no stale write to object storage was observed.
- **The drill was on copies.** The bots were not running on the volumes. One of twelve hermes takeovers failed to mount, after the epoch had advanced. hermes-wsl was on an older engine than the other two hosts, and its takeover time includes the secrets broker.
- **Samples are small.** Cycle measurements used n = 10. Stale-read measurements used n = 2. The production cost window is one night, not a steady daytime workload. The benchmarks page says orphan segment deletion was not confirmed, while the README says deletion was verified in milestone 8. The two documents disagree, so this note does not treat that point as settled.

## Roadmap

An unpublished launch blog draft lists what comes next: automatic restart after host replacement, frequent health checks, direct-mount mode for selected agents, automatic failover driven by an always-on watcher, and point-in-time restore.

The known-issues page says the PITR handover races remain open in v0.1.1 and that fixes are planned for v0.1.2. Enabling history on all volumes was postponed until after the v0.1.0 release.


## Try it

```bash
git clone https://github.com/xgluko/keelstate.git && cd keelstate
scripts/install-keelstate.sh
demo/takeover-failback-demo.sh
```

The repository is [https://github.com/xgluko/keelstate](https://github.com/xgluko/keelstate). The release is [v0.1.1](https://github.com/xgluko/keelstate/releases/tag/v0.1.1).
