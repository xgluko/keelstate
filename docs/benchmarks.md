# Benchmarks and cost model

Measured on live Cloudflare R2, 30–31 December 2026. These are the original measurements; figures refreshed for v0.1.3 on 2 January 2027 are listed in the [README](https://github.com/xgluko/keelstate/blob/main/README.md#measured-results). Releases ship stock ZeroFS 2.3.7; the optional patched build ("engine + patch", "patched") is not included in releases, and its figures are kept here for reference. Request counts come from a local SigV4 proxy that classifies every request on the wire. Raw reports from the engine test suite are in [`experiments/`](https://github.com/xgluko/keelstate/tree/main/experiments/).

Configurations compared:

- **baseline**: previous engine revision with stock ZeroFS 2.3.7
- **engine**: current engine with stock ZeroFS 2.3.7
- **engine + patch**: current engine with the optional cost-tuning patch (`--cost-tuning`)

## Request cost per sync cycle (live R2, n = 10 per configuration)

A *warm* cycle writes, waits 12 s and flushes on an already mounted volume. A *cold* cycle promotes, writes, flushes and unmounts.

| | baseline | engine | engine + patch |
|---|---|---|---|
| First init + sweep, Class A (LIST) | 282 (263) | 282 (263) | **26 (7)** |
| Warm cycle, Class A, median / mean | 7.5 / 7.9 | 5.5 / 6.6 | **4.0 / 5.8** |
| Warm cycle, Class B, median | 32 | 27.5 | **8** |
| Cold cycle, Class A, median / mean | 27.5 / 28.3 | 27.5 / 29.6 | **23.0 / 23.3** |
| Idle 310 s, Class B (per minute) | 496 (96.0) | 514 (99.5) | 188 (36.4) |

Warm-cycle Class A fell 47% from baseline to engine + patch; cold-cycle Class A fell 16%. The engine alone on stock ZeroFS improves warm cycles but not cold ones.

## Idle mounted volume, one-hour run

Two test volumes, one on stock and one on patched ZeroFS, stayed mounted in parallel without writes for 61 minutes (02:21–03:22 UTC, 31 December 2026).

| | stock ZeroFS | patched ZeroFS |
|---|---|---|
| Class A per minute | 0.131 | **0** |
| Class B per minute | 96.1 | **16.0** |
| Total over the run | 8 A / 5,885 B | 0 A / 982 B |
| Server memory | ~68 MiB | ~71 MiB |

The patched build's idle Class A seen in the 310 s window (~2.9 per minute) turned out to be deferred work right after mount: over the hour it made no Class A requests. With no volume mounted, production traffic was 0 Class A and 0 Class B over a 10-minute window.

Monthly estimate for one volume mounted continuously for 30 days: stock ~5.7k Class A and ~4.15M Class B; patched ~0 Class A and ~0.69M Class B.

## Segment listing at startup

With 1,250 segments spread over all 256 shards, stock ZeroFS issued 256 LIST requests on `segments/`; the patched build issued 2 LIST requests (1 continuation token). Both reached the same 1,250 objects.

## Crash recovery and fencing (live R2)

- **SIGKILL after flush**, 5 rounds on engine + patch: after each kill the volume was remounted and the SHA-256 of every previously written file matched, 5/5. Each round cost 17–23 Class A.
- **Active fencing, patched → stock:** the stale patched writer's flush returned `rc=4 fenced`.
- **Reverse direction, stock → patched:** the stale stock writer's flush returned `rc=6 not_mounted`, because its ZeroFS process had already been stopped by the watchdog. The stale write was not published, but `rc=4` was not returned. Treat `rc=6` from a stale writer as fenced.
- **Idle stale writer** (manifest poll 30 s, n = 2): the last successful read happened 25.42 s and 25.01 s after takeover began; the first failed read came at 26.58 s and 25.51 s. A stale idle mount can serve cached reads for about 25 s.

## Garbage collection on short mounts

On local S3, a second mount lasting 5 s still deleted aged manifests (stock 9 → 3, patched 8 → 3), because SlateDB runs GC at startup. Deletion of orphan segments was **not** confirmed for either build; the attempts to create a real orphan did not produce one.

## Failover drill on the production fleet

Planned takeover of a shared dataset by a standby host, stock ZeroFS, 02:44 UTC on 31 December 2026:

| Step | Time | Result |
|---|---:|---|
| Takeover with full verification | 18.6 s (volume ready after 6.29 s) | epoch 17 → 18 |
| Verification | included above | 2,143 files, 1 SQLite database, 0 errors |
| Failback on the standby (flush + unmount) | 3.9 s | data written, volume unmounted |
| Pull-back on the primary | 11.3 s | primary owner again, epoch 19 |

No data loss was found. One SQLite database differed byte for byte from the live copy, but all table contents matched and both copies passed the integrity check.

## Production spend

Production fleet: 35 datasets, 3.15 GB, replication mode. On 2 January 2027 the production fleet had 38 datasets and 3.16 GB, and Cloudflare reported 11,607 Class A and 29,588 Class B for production in January up to 09:24 MSK.

| Hour (UTC), 31 Dec | Primary host ledger: A / B | Cloudflare, production bucket: A / B |
|---|---:|---:|
| 01:00–02:00 | 2 / 1 | 2 / 1 |
| 02:00–03:00 | 1,239 / 8,334 | 1,069 / 6,958 |
| 03:00–03:35 | 2 / 1 | 2 / 1 |
| **Total** | **1,243 / 8,336** | **1,073 / 6,960** |

Almost all of the 05:00–06:00 spend is recovery after the primary machine was replaced, plus the daily checksum verification of all volumes. Earlier that night, during rollout with many restarts, the bucket used 3,340 A / 21,215 B (01:00–02:00) and 1,899 A / 19,453 B (02:00–03:00).

## Cost model

R2 pricing: free each month are 1,000,000 Class A, 10,000,000 Class B and 10 GB storage. Above that, $4.50 per million Class A operations and $0.36 per million Class B operations (billed per started million). Deletes are free.

### Replication mode, 35 datasets, monthly projection

Assumptions: 30 days; an idle dataset syncs once a day (checksum verification) with a cold cycle; idle Class B is counted as if hot mounts stayed mounted 24 h, although the daemon unmounts them after 600 s.

| Scenario | baseline, 2 hot | engine + stock, 2 hot | engine + patch |
|---|---|---|---|
| Observed: 1 active dataset, ~88 cycles/day, 34 idle × 1 cold/day | 319k A, 8.29M B, **$0** | 501k A, 8.60M B, **$0** | 4 hot: 541k A, 2.56–6.29M B, **$0** |
| 3 active × every 5 min × 8 h = 288 cycles/day | 426k A, 8.29M B, **$0** | 607k A, 8.60M B, **$0** | 4 hot: 576k A, 2.56–6.29M B, **$0** |
| 5 active × every 5 min × 4 h = 240 cycles/day | 444k A, 8.29M B, **$0** | 631k A, 8.60M B, **$0** | 4 hot: 593k A, 2.56–6.29M B, **$0** |

Note: the "engine + patch" column was projected with 4 hot mounts, while the other two columns use 2 hot mounts, so its Class A totals are not directly comparable. Its Class B range spans the steady-state idle rate and the higher startup rate.

Linear extrapolation of the 04:00–06:35 production window gives about 344k Class A and 2.31M Class B per month, which is an overestimate because the window includes the daily full verification.

The patched ZeroFS is not needed to stay within the free tier in replication mode; it adds headroom.

### Direct-mount mode

| Continuously mounted volumes | Stock ZeroFS, Class B/month | Patched, Class B/month |
|---|---:|---:|
| 1 | ~4.15M | ~0.69M |
| 4 | ~16.6M (over the free 10M) | ~2.8M |
| 35 | ~145M, about **$49/month** above the free tier | ~24M, about **$5–6/month** above the free tier |

## Caveats

- Samples are small (n = 10 per cycle type; n = 2 for stale reads), and the production window is one night, not a steady daytime workload.
- Projections assume the observed mix of active and idle datasets.
- Orphan segment deletion is unverified.

## Live-mount latency

A separate pilot mounted a canary dataset directly (default profile, live R2) and compared it with local disk:

| Operation | Local disk, p50 / p95 | Live ZeroFS mount over R2, p50 / p95 |
|---|---:|---:|
| SQLite WAL commit, `synchronous=FULL` | 0.12 ms / 0.16 ms | **681.5 ms / 902.0 ms** |
| Atomic JSON write + fsync | 0.18 ms / 0.21 ms | 576.5 ms / 1,151.2 ms |
| Cached file read | 0.01 ms / 0.01 ms | 0.26 ms / 0.36 ms |

Sixty durable writes (30 SQLite WAL commits and 30 JSON writes) on the live mount used 517 Class A and 774 Class B requests, about 8.6 Class A per durable write. The same pilot confirmed crash safety: 20/20 `synchronous=FULL` commits survived `kill -9` of ZeroFS without an explicit flush, and `integrity_check` returned `ok`. The latency and request cost are why production uses copy-only replication from local folders instead of live mounts.
