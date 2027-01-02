<p align="center">
  <img src="https://raw.githubusercontent.com/xgluko/keelstate/main/docs/assets/logo-512.png" alt="Keelstate logo" width="160">
</p>

# Keelstate{{TITLE_SUFFIX}}

**Durable, encrypted state for AI agents, with one fenced writer and verified takeover in seconds.**

{{BADGES}}
{{DASHBOARD}}

![Keelstate demo: mount, write, takeover in under a second, the old writer fenced with rc=4, failback](https://raw.githubusercontent.com/xgluko/keelstate/main/demo/takeover-failback.gif)

## What it is

Keelstate gives each AI agent a normal directory whose contents are stored, encrypted, in an S3-compatible bucket (Cloudflare R2, AWS S3, MinIO). Exactly one host writes a dataset at a time. Another host can take it over in seconds, and the previous writer is fenced so it cannot publish stale writes.

It was built to keep a fleet of long-running agents working when the machine, or the account, that runs them fails: the agent's files, SQLite databases and memory notes are replicated to object storage, and a standby host can pick them up.

Implementations: [Python](https://github.com/xgluko/keelstate) (reference) · [Rust](https://github.com/xgluko/keelstate-rs) · [Blood](https://github.com/xgluko/keelstate-blood) · Rust + Verus · Rattle · MoonBit · Bend 2 (hybrid). The dashboard compares them side by side.

## {{IMPL_HEADING}}

{{IMPL_BLOCK}}

## How it works

- **Storage is the source of truth.** Data and ownership records live in the bucket, not on any host.
- **Takeover is a compare-and-swap on the epoch.** The new owner advances the epoch; the old owner is fenced on its next flush (`rc=4`, or `rc=6` if its watchdog already stopped ZeroFS).
- **ZeroFS 2.3.7** stores the POSIX directory as encrypted, compressed objects in S3. Releases use the stock build.
- **Cost is engineered.** Object stores bill per request, so Keelstate measures and budgets Class A/B operations.

Details: [architecture]({{PY}}docs/architecture.md) and [reference details]({{PY}}docs/readme-details.md#architecture).

## Features

| Feature | What it does |
|---|---|
| Fenced takeover and failback | `promote`, `flush`, `unmount`, standby takeover and failback with epoch fencing |
| Fleet replication | Sync daemon copies agents' local folders to object storage; health check and budget reconciliation |
| Snapshot history (experimental, off by default) | `keelstate history` stores encrypted snapshots and restores them into a new directory. Needs `cryptography>=51.0.1` |
| Orphan sweeper (opt-in) | `keelstate sweep-orphans` removes unreferenced segments; dry run unless `--apply` |
| Budget-aware cadence | `keelstate cadence` picks sync intervals and pauses sync near the budget limit |
| SQLite WAL lane (opt-in) | `keelstate sqlite-lane` ships SQLite changes to object storage |

Which of these work in this implementation is stated in the implementation block above.

## Measured results

Figures are for **Python and Rust v0.1.3 on stock ZeroFS 2.3.7**, the build that releases ship. Partial ports do not reproduce all of these operations. Measurements on a local S3-compatible test server are marked *local S3*; the others were taken on live Cloudflare R2.

<picture>
  <source media="(max-width: 600px)" srcset="{{ASSET}}measured-results-mobile.png">
  <img alt="Keelstate v0.1.3 measured results: takeover by another host 451 ms and failback 362 ms (medians, local S3); crash recovery 5/5 after SIGKILL right after flush (local S3); 38 production datasets, 3.16 GB. Live R2 on 31 Dec 2026: takeover drill 7.18 s median to first read, planned production takeover 18.6 s with full verification, failback 3.9 s plus 11.3 s pull-back." src="{{ASSET}}measured-results.png" width="100%">
</picture>

<details>
<summary>Exact figures, sources and dates</summary>

| Measurement | Result | Where and when |
|---|---|---|
| Takeover by another host (`promote` on the second host, data verified) | median **451 ms** (v0.1.2: 453 ms), 22 Class A | local S3, 2 Jan 2027, 6 runs per version |
| Failback to the first host | median **362 ms** (v0.1.2: 358 ms), 21 Class A | local S3, 2 Jan 2027, 6 runs per version |
| Crash recovery: `SIGKILL` of ZeroFS right after flush, then takeover by the other host | **5/5** rounds with identical SHA-256 of every file; SQLite `integrity_check` ok | local S3, 2 Jan 2027 |
| Cold promote / flush / unmount | medians **396 ms / 108 ms / 308 ms** | local S3, 2 Jan 2027, 6 runs |
| CLI startup, `keelstate --help`, warm bytecode cache | **45.9 ms** (Python); Rust edition **1.70 ms** | 2 Jan 2027 |
| Takeover drill on copies of real datasets, stock ZeroFS | median **7.18 s** to first read (max 8.84 s, n=12); data identical 12/12; old writer fenced with `rc=4` 12/12 | live R2, 31 Dec 2026 |
| Planned takeover of a shared production dataset, with full verification | **18.6 s** total, volume ready after **6.3 s**; 2,143 files and 1 SQLite database, 0 errors | live R2, 31 Dec 2026 |
| Production failback | **3.9 s** on the standby, plus **11.3 s** to pull the copy back to the primary | live R2, 31 Dec 2026 |
| Crash recovery: 5 rounds of `SIGKILL` right after flush | **5/5** remounts with identical SHA-256 of all previously written files (measured with the optional patched ZeroFS build) | live R2, 30–31 Dec 2026 |
| Warm / cold sync cycle, Class A, median, n=10 | **5.5 / 27.5** | live R2, 30–31 Dec 2026 |
| First startup sweep of a volume, Class A | **282** (local S3, v0.1.3: 281) | live R2, 30–31 Dec 2026 |
| Idle mounted volume, Class B per minute | **96.1** | live R2, 61-minute run, 31 Dec 2026 |
| Production fleet | **38 datasets, 3.16 GB** replicated to R2 | 2 Jan 2027 |
| Production R2 use, January month to date | **11,607 Class A, 29,588 Class B** (Cloudflare figures) | 2 Jan 2027, 09:24 MSK |

The optional patched ZeroFS build is not shipped in releases. Its older request-cost figures are kept in [docs/benchmarks.md]({{PY}}docs/benchmarks.md) for reference only.

</details>

Full tables and method: [benchmarks and cost model]({{PY}}docs/benchmarks.md).

<!-- if:blood -->
## Comparison: Blood vs Rust

<picture>
  <source media="(max-width: 600px)" srcset="{{ASSET}}blood-vs-rust-mobile.png">
  <img alt="Blood vs Rust: Blood is 2.7x faster at startup and 4.1x faster at listing snapshots, uses 1.4x less peak memory and has a 7.8x smaller binary; Rust restores snapshots 2.2x faster, has 18/18 working features compared with Blood's 2/18 plus 12 partial, and uses audited cryptography." src="{{ASSET}}blood-vs-rust.png" width="100%">
</picture>

Compared with [Rust](https://github.com/xgluko/keelstate-rs), Blood starts 2.7× faster, lists snapshots 4.1× faster, uses 1.4× less peak memory and has a 7.8× smaller binary, while Rust restores snapshots 2.2× faster and implements far more features with audited cryptography. Blood's comparison with Rust is in the [Blood repository](https://github.com/xgluko/keelstate-blood#comparison-blood-vs-rust).

<!-- else -->
## Speed: Rust vs Python

<picture>
  <source media="(max-width: 600px)" srcset="{{ASSET}}rust-vs-python-mobile.png">
  <img alt="Rust vs Python, Keelstate v0.1.3, median latency on local mock S3: startup 19.2x to 37.4x faster in Rust; local commands 8.5x to 32.0x faster; S3/PITR commands 1.7x to 2.5x faster; peak memory 1.7x to 6.6x lower." src="{{ASSET}}rust-vs-python.png" width="100%">
</picture>

The [Rust edition](https://github.com/xgluko/keelstate-rs) starts 19.2×–37.4× faster than [Python](https://github.com/xgluko/keelstate) and uses 1.7×–6.6× less peak memory; mounted file I/O runs in the same stock ZeroFS binary in both. Exact figures: [Rust vs Python benchmarks]({{PY}}docs/readme-details.md#rust-vs-python-benchmarks). Blood's comparison with Rust is in the [Blood repository](https://github.com/xgluko/keelstate-blood#comparison-blood-vs-rust).

<!-- endif -->

## Cost model

Cloudflare R2 free tier per month: 1,000,000 Class A operations, 10,000,000 Class B operations, 10 GB storage. Beyond that: $4.50 per million Class A operations and $0.36 per million Class B operations (billed per started million).

- **Replication mode (production).** Agents write to local folders; a daemon copies changed datasets to R2 every few minutes and unmounts volumes idle for 10 minutes. Projected monthly use for a 35-dataset fleet (31 Dec 2026; the fleet now has 38 datasets): about 0.34–0.63 million Class A and 2.3–8.6 million Class B, i.e. **$0/month** on stock ZeroFS 2.3.7.
- **Continuously mounted volumes.** One stock volume mounted all month costs about 4.15 million Class B. Running 35 agents directly on mounted volumes would cost roughly **$49/month**, so idle volumes must be unmounted automatically.

Details and assumptions: [cost model]({{PY}}docs/benchmarks.md#cost-model).

## Status

- **Python and Rust v0.1.3 are released.** Other implementations are experimental ports; the dashboard shows how much of v0.1.3 each one covers.
- Working system, not a finished product. Production uses replication from local folders, and failover is operator-initiated.
- Snapshot history (PITR) is experimental, off by default and restore-to-path only.
- Linux x86-64.

Known issues and limitations: [known issues]({{PY}}docs/known-issues.md) and [reference details]({{PY}}docs/readme-details.md#limitations).

## Documentation

- [Quick start and demo]({{PY}}docs/readme-details.md#30-second-quickstart) · [Quickstart guide]({{PY}}docs/quickstart.md) · [Fleet mode]({{PY}}docs/fleet-mode.md) · [Failover runbook]({{PY}}docs/failover-runbook.md)
- [Architecture]({{PY}}docs/architecture.md) · [Benchmarks]({{PY}}docs/benchmarks.md) · [Troubleshooting]({{PY}}docs/troubleshooting.md) · [Comparison]({{PY}}docs/comparison.md)
- [Reference details moved from the README]({{PY}}docs/readme-details.md) · [How we built Keelstate](https://xgluko.github.io/keelstate/blog/how-we-built-keelstate/)

## License

Keelstate's own code is under the [MIT License]({{PY}}LICENSE). ZeroFS is a separate program under the GNU AGPL-3.0. See [NOTICE]({{PY}}NOTICE).
