<p align="center">
  <img src="https://raw.githubusercontent.com/xgluko/keelstate/main/docs/assets/logo-512.png" alt="Keelstate logo" width="160">
</p>

# Keelstate

**Durable, encrypted state for AI agents, with one fenced writer and verified takeover in seconds.**

[![CI](https://github.com/xgluko/keelstate/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate/actions/workflows/ci.yml) [![Latest release](https://img.shields.io/github/v/release/xgluko/keelstate)](https://github.com/xgluko/keelstate/releases/latest) [![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
<!-- keelstate-dashboard:start -->
## Keelstate at a glance

<picture>
  <source media="(max-width: 600px)" srcset="docs/dashboard/keelstate-dashboard-mobile.png">
  <img alt="Keelstate comparison: features, speed, reliability and agent support for Python, Rust, Blood, Rattle, Rust + Verus, MoonBit and hybrid Bend 2" src="docs/dashboard/keelstate-dashboard.png" width="100%">
</picture>

Implementations: [Python](https://github.com/xgluko/keelstate) · [Rust](https://github.com/xgluko/keelstate-rs) · [Blood](https://github.com/xgluko/keelstate-blood) · Rattle · Rust + Verus · MoonBit · Bend 2 (hybrid).

<details><summary>Comparison table and measurement details</summary>

| Implementation | Status | Working features | Startup | Tests | Verification | Setup | JSON errors |
|---|---|---:|---:|---:|---|---|---:|
| Python | released 0.1.3 | 18/18 | 45.9 ms | 422/422 | Tests only | Single installer | 3/3 |
| Rust | released 0.1.3 | 18/18 | 1.70 ms | 218/218 | Tests only | 4 commands | 3/3 |
| Blood | partial | 2/18 (+12 partial) | 0.62 ms | 137/137 | 4 model-checked | 4 commands | 2/3 |
| Rattle | model only | 0/18 (+4 partial) | not comparable | 8/8 | 19 proved | n/a | n/a |
| Rust + Verus | ready 0.1.3 | 18/18 | 1.62 ms | 222/222 | 19 proved | 4 commands | 3/3 |
| MoonBit | partial | 1/18 (+11 partial) | 0.83 ms | 9/9 | 15 proved | 2 commands | 3/3 |
| Bend 2 (hybrid) | model only | 0/18 (+7 partial) | not comparable | 13/13 | 8 proved | 2 commands | 0/3 |

| Metric | Python | Rust | Blood | Rattle | Rust + Verus | MoonBit | Bend 2 (hybrid) |
|---|---:|---:|---:|---:|---:|---:|---:|
| List snapshots | 71.5 ms | 7.36 ms | 1.78 ms | not comparable | 7.04 ms | 4.43 ms | not comparable |
| Restore snapshots | 198 ms | 111 ms | 242 ms | not comparable | 98.8 ms | 169 ms | not comparable |
| Create snapshot | 223 ms | 119 ms | different work | not comparable | 119 ms | 59.1 ms | not comparable |
| Peak memory | 39.4 MiB | 22.6 MiB | 15.8 MiB | not comparable | 22.6 MiB | 35.0 MiB | not comparable |
| Download size | 0.98 MiB | 13.0 MiB | 1.67 MiB | no binary | 13.1 MiB | 2.48 MiB | not comparable |
| Cross-version tests | reference | 103/104 | 82/82 | n/a | 130/131 | 36/36 | 56/56 |
| Encryption libraries | Audited libs | Audited libs | Unaudited libs | none | Audited libs | OpenSSL | none |
| Source lines | 18,992 | 54,430 | 17,338 | 1,027 | 55,847 | 5,035 | 3,324 |
| Language maturity | stable | stable | pre-alpha | research | beta | beta | pre-alpha |

**Features.** A feature counts as working when it normally behaves like the Python reference, allowing minor differences. Python and Rust are released as 0.1.3. Rust and Rust + Verus provide the same main functionality; their minor differences are a few experimental promotion options, no support for abbreviated option names, no separate history command alias, and no support for JSON integers larger than 64 unsigned bits. The same standard applies to Blood and MoonBit: commands that implement only a simplified substitute for the Python command count as partial. MoonBit's snapshot history is partial because deleting old snapshots is disabled. Bend 2 is a hybrid: Bend makes the decisions, while Python handles storage and input/output.

**Measurements.** Python, Rust (the released 0.1.3 binary), Rust + Verus, Blood and MoonBit were timed in turn in a single run on the same generated dataset (303 files, about 9.3 MB) and the same local S3-compatible storage server, after warm-up runs. Times are medians. Startup runs the command with --help. Restores were checked for identical file contents and permissions. The computer was also running other work, so ratios are more meaningful than absolute times.

**Comparability.** Only implementations with at least one working feature are compared on speed, memory and size. Blood's snapshot makes fewer storage requests than Python and Rust, so its snapshot time is not compared. A new snapshot containing changed data was created by Python, Rust and MoonBit and restored by Python with identical contents and permissions; MoonBit uses the same sequence of storage requests and locks the history while writing. Download size is the stripped main binary for compiled implementations and the source files for Python, excluding the Python runtime.

**Reliability.** Test suites differ between implementations, so counts are not a common score. Cross-version tests count input cases or operation traces, not individual output fields or repeated operations; MoonBit also has a separate set of 2,760 parameter combinations for its snapshot scheduling policy. Rust and Rust + Verus each fail one cross-version test involving very large integers. Formal verification counts distinct meaningful properties, combining helper proofs and duplicate statements. MoonBit uses OpenSSL for encryption and hashing when that library is available, otherwise its own implementations that have not been independently audited. Python test counts come from [continuous integration](https://github.com/xgluko/keelstate/actions/runs/53281380889): 422 passed, 1 skipped. Rust test counts come from [continuous integration](https://github.com/xgluko/keelstate-rs/actions/runs/53281387463): 218 passed, 1 skipped. — means no measurement is available; n/a means not applicable.

**For agents.** Setup commands are the documented commands from cloning to having a runnable program, excluding the connection to cloud storage. Python has a single installer that also installs the storage engine. JSON error support was tested by running three commands with a missing configuration file: success means the command returns JSON containing a reason and an exit code matching the process exit code.

- **Python** (3 commands): `git clone … && cd keelstate`, `scripts/install-keelstate.sh` (installs Keelstate and the storage engine).
- **Rust** (4 commands): `sudo apt-get install …`, `git clone … && cd keelstate-rs`, `cargo build --locked --workspace --release`.
- **Blood** (4 commands): `sudo apt-get install …`, `git clone …`, `cd keelstate-blood`, `blood build -o bin/keelstate`.
- **Rust + Verus** (4 commands): the same dependency installation, cloning and directory change as Rust, then `cargo build --locked --workspace --release`; a separate Verus command checks the proofs.
- **MoonBit** (2 commands): enter the project directory, `moon build --target native --release` (MoonBit toolchain and C compiler required).
- **Bend 2 (hybrid)** (2 commands): enter the project directory, `bend src/LiveMain.bend -o bin/keelstate-bend-live` (Bend and Python 3 required).

</details>
<!-- keelstate-dashboard:end -->

![Keelstate demo: mount, write, takeover in under a second, the old writer fenced with rc=4, failback](https://raw.githubusercontent.com/xgluko/keelstate/main/demo/takeover-failback.gif)

## What it is

Keelstate gives each AI agent a normal directory whose contents are stored, encrypted, in an S3-compatible bucket (Cloudflare R2, AWS S3, MinIO). Exactly one host writes a dataset at a time. Another host can take it over in seconds, and the previous writer is fenced so it cannot publish stale writes.

It was built to keep a fleet of long-running agents working when the machine, or the account, that runs them fails: the agent's files, SQLite databases and memory notes are replicated to object storage, and a standby host can pick them up.

Implementations: [Python](https://github.com/xgluko/keelstate) (reference) · [Rust](https://github.com/xgluko/keelstate-rs) · [Blood](https://github.com/xgluko/keelstate-blood) · Rust + Verus · Rattle · MoonBit · Bend 2 (hybrid). The dashboard compares them side by side.

## Python implementation

**Python implementation (reference), released as v0.1.3.** Status: working system that runs a 38-dataset fleet, not a finished product.

Try a takeover and failback on your own machine, with a local S3 server and no cloud account:

```bash
git clone https://github.com/xgluko/keelstate.git && cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh
demo/takeover-failback-demo.sh --fast
```

Needs Linux x86-64, `/dev/fuse`, `fusermount3`, Python 3.11+ and `rclone`. Connecting a real bucket, fleet mode and the demo are described in [reference details](docs/readme-details.md#quick-start).

All features listed below are implemented. The optional patched ZeroFS build is not included in releases.

## How it works

- **Storage is the source of truth.** Data and ownership records live in the bucket, not on any host.
- **Takeover is a compare-and-swap on the epoch.** The new owner advances the epoch; the old owner is fenced on its next flush (`rc=4`, or `rc=6` if its watchdog already stopped ZeroFS).
- **ZeroFS 2.3.7** stores the POSIX directory as encrypted, compressed objects in S3. Releases use the stock build.
- **Cost is engineered.** Object stores bill per request, so Keelstate measures and budgets Class A/B operations.

Details: [architecture](docs/architecture.md) and [reference details](docs/readme-details.md#architecture).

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
  <source media="(max-width: 600px)" srcset="docs/shared-readme/assets/measured-results-mobile.png">
  <img alt="Keelstate v0.1.3 measured results: takeover by another host 451 ms and failback 362 ms (medians, local S3); crash recovery 5/5 after SIGKILL right after flush (local S3); 38 production datasets, 3.16 GB. Live R2 on 31 Dec 2026: takeover drill 7.18 s median to first read, planned production takeover 18.6 s with full verification, failback 3.9 s plus 11.3 s pull-back." src="docs/shared-readme/assets/measured-results.png" width="100%">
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

The optional patched ZeroFS build is not shipped in releases. Its older request-cost figures are kept in [docs/benchmarks.md](docs/benchmarks.md) for reference only.

</details>

Full tables and method: [benchmarks and cost model](docs/benchmarks.md).

## Speed: Rust vs Python

<picture>
  <source media="(max-width: 600px)" srcset="docs/shared-readme/assets/rust-vs-python-mobile.png">
  <img alt="Rust vs Python, Keelstate v0.1.3, median latency on local mock S3: startup 19.2x to 37.4x faster in Rust; local commands 8.5x to 32.0x faster; S3/PITR commands 1.7x to 2.5x faster; peak memory 1.7x to 6.6x lower." src="docs/shared-readme/assets/rust-vs-python.png" width="100%">
</picture>

The [Rust edition](https://github.com/xgluko/keelstate-rs) starts 19.2×–37.4× faster than [Python](https://github.com/xgluko/keelstate) and uses 1.7×–6.6× less peak memory; mounted file I/O runs in the same stock ZeroFS binary in both. Exact figures: [Rust vs Python benchmarks](docs/readme-details.md#rust-vs-python-benchmarks). Blood's comparison with Rust is in the [Blood repository](https://github.com/xgluko/keelstate-blood#comparison-blood-vs-rust).

## Cost model

Cloudflare R2 free tier per month: 1,000,000 Class A operations, 10,000,000 Class B operations, 10 GB storage. Beyond that: $4.50 per million Class A operations and $0.36 per million Class B operations (billed per started million).

- **Replication mode (production).** Agents write to local folders; a daemon copies changed datasets to R2 every few minutes and unmounts volumes idle for 10 minutes. Projected monthly use for a 35-dataset fleet (31 Dec 2026; the fleet now has 38 datasets): about 0.34–0.63 million Class A and 2.3–8.6 million Class B, i.e. **$0/month** on stock ZeroFS 2.3.7.
- **Continuously mounted volumes.** One stock volume mounted all month costs about 4.15 million Class B. Running 35 agents directly on mounted volumes would cost roughly **$49/month**, so idle volumes must be unmounted automatically.

Details and assumptions: [cost model](docs/benchmarks.md#cost-model).

## Status

- **Python and Rust v0.1.3 are released.** Other implementations are experimental ports; the dashboard shows how much of v0.1.3 each one covers.
- Working system, not a finished product. Production uses replication from local folders, and failover is operator-initiated.
- Snapshot history (PITR) is experimental, off by default and restore-to-path only.
- Linux x86-64.

Known issues and limitations: [known issues](docs/known-issues.md) and [reference details](docs/readme-details.md#limitations).

## Documentation

- [Quick start and demo](docs/readme-details.md#30-second-quickstart) · [Quickstart guide](docs/quickstart.md) · [Fleet mode](docs/fleet-mode.md) · [Failover runbook](docs/failover-runbook.md)
- [Architecture](docs/architecture.md) · [Benchmarks](docs/benchmarks.md) · [Troubleshooting](docs/troubleshooting.md) · [Comparison](docs/comparison.md)
- [Reference details moved from the README](docs/readme-details.md) · [How we built Keelstate](https://xgluko.github.io/keelstate/blog/how-we-built-keelstate/)

## License

Keelstate's own code is under the [MIT License](LICENSE). ZeroFS is a separate program under the GNU AGPL-3.0. See [NOTICE](NOTICE).
