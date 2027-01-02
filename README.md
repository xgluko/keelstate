<p align="center">
  <img src="docs/assets/logo-512.png" alt="Keelstate logo" width="160">
</p>

# Keelstate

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

**Durable, encrypted state for AI agents, with one fenced writer and verified takeover in seconds.**

[![CI](https://github.com/xgluko/keelstate/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate/actions/workflows/ci.yml) [![Security](https://github.com/xgluko/keelstate/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate/actions/workflows/security.yml) [![CodeQL](https://github.com/xgluko/keelstate/actions/workflows/codeql.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate/actions/workflows/codeql.yml) [![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/xgluko/keelstate/badge)](https://scorecard.dev/viewer/?uri=github.com/xgluko/keelstate) [![Latest release](https://img.shields.io/github/v/release/xgluko/keelstate)](https://github.com/xgluko/keelstate/releases/latest) [![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

![Keelstate demo: mount, write, takeover in under a second, the old writer fenced with rc=4, failback](demo/takeover-failback.gif)

## 30-second quickstart

Keelstate gives each AI agent a normal directory whose contents are stored, encrypted, in an S3-compatible bucket (Cloudflare R2, AWS S3, MinIO). Exactly one host writes a dataset at a time. Another host can take it over in seconds, and the previous writer is fenced so it cannot publish stale writes.

Watch a takeover and failback on your own machine, with a local S3 server and no cloud account:

```bash
git clone https://github.com/xgluko/keelstate.git && cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh
demo/takeover-failback-demo.sh --fast
```

Needs Linux x86-64, `/dev/fuse`, `fusermount3`, Python 3.11+ and `rclone` (on `PATH`, in `$HOME/bin`, or set `RCLONE_BIN`). The short `TMPDIR` avoids overlong Unix-socket paths on hosts that set a deeply nested temporary directory. The demo mounts a dataset, writes to it, lets a second host take over, shows the old writer rejected with `rc=4`, then fails back, and ends with `DEMO PASS`. In the recording above the takeover took under a second. To connect a real bucket, see [Quick start](#quick-start).

Keelstate (development codename *Grail*) gives each agent a normal POSIX directory whose contents live in an object store such as Cloudflare R2, AWS S3 or MinIO. Any host that holds the credentials can take that directory over in seconds. A monotonically increasing *epoch* stored in the bucket makes sure that a host that lost ownership cannot publish stale writes.

It was built to keep a fleet of long-running agents working when the machine, or the account, that runs them fails: the agent's files, SQLite databases and memory notes are replicated to object storage, and a standby host (another agent box, a WSL machine, a small server) can pick them up.

> Scope: this repository contains the core coordinator and storage engine (`keelstate`, `grailctl`, `bot-ws`) and the fleet tools in [`fleet/`](fleet/): the sync daemon, the standby takeover and failback kit, pull-back and merge-back, roster sync, health check, budget reconciliation and the primary liveness watcher. See [Fleet mode](#fleet-mode).

> Status: **v0.1.3**. This is a working system that has run a 35-dataset fleet, not a finished product. Read [Limitations](#limitations) before relying on it.

## Why

Agents accumulate state: notes, databases, project files, credentials caches, conversation artifacts. That state usually sits on one machine's local disk. When the machine is replaced, the account is lost, or the agent runtime moves, the state is stranded or silently stale.

Keelstate treats agent state as a dataset with exactly one writer at a time:

- **Storage is the source of truth.** Data and ownership records live in the bucket, not on any host.
- **Takeover is a compare-and-swap on the epoch.** The new owner advances the epoch; the old owner is fenced on its next flush.
- **Cost is engineered.** Object stores bill per request. Idle mounted volumes are the main cost, so the project measures and budgets Class A/B operations and ships an optional ZeroFS patch that cuts idle reads.

## Architecture

```mermaid
flowchart LR
  subgraph A["Host A (primary)"]
    BA["Agent / sync daemon"] --> MA["FUSE mount<br/>dataset dir"]
    MA --> ZA["ZeroFS 2.3.7"]
    CA["keelstate<br/>epoch + flush + budget"]
  end
  subgraph B["Host B (standby)"]
    BB["Agent on standby"] --> MB["FUSE mount<br/>dataset dir"]
    MB --> ZB["ZeroFS 2.3.7"]
    CB["keelstate"]
  end
  ZA -- "encrypted segments,<br/>manifests" --> S3[("S3-compatible bucket<br/>Cloudflare R2 / S3 / MinIO")]
  ZB -- "encrypted segments,<br/>manifests" --> S3
  CA -- "CAS owner.json<br/>epoch, owner, generation" --> S3
  CB -- "CAS owner.json<br/>epoch, owner, generation" --> S3
  W["External watcher<br/>(optional, read-only)"] -. "checks primary liveness" .-> A
```

Components:

| Component | Role |
|---|---|
| `bin/keelstate` | Coordinator CLI (front end; `bin/grailctl` is kept as a compatibility alias): `preflight`, `promote`, `status`, `flush`, `unmount`, `reconcile`, `sweep-orphans` (opt-in), `usage`, `cadence`, `history` (experimental PITR) and `sqlite-lane` (opt-in). Owns the S3 epoch protocol. |
| `bin/bot-ws` | Workspace manager around ZeroFS: mounts, watchdogs, stale-mount cleanup. |
| `lib/s3_epoch.py` | Standard-library SigV4 client for the conditional-write (CAS) ownership record. |
| `lib/r2_usage.py` | Per-host monthly Class A/B ledger and Class A budget evaluator. |
| `bin/keelstate-history`, `lib/pitr_lib.py` | Experimental point-in-time history: encrypted snapshots and restore into a new directory. Off by default (`pitr_enabled=false`). Needs `cryptography>=51.0.1`. |
| `lib/rpo_policy.py` | Priority-lane sync cadence (30 s by default) with a graduated budget guard. |
| `lib/sqlite_lane.py` | Opt-in SQLite WAL-shipping lane. Off by default. |
| ZeroFS 2.3.7 | Third-party filesystem that stores POSIX files as encrypted, compressed objects in S3 (AGPL-3.0, used as a separate process). |
| `patches/zerofs-v2.3.7-keelstate-cost-knobs.patch` | Optional cost-tuning patch for ZeroFS (opt-in via `--cost-tuning`). |

Details: [docs/architecture.md](docs/architecture.md).

## Quick start

Requirements: Linux x86-64 (the official ZeroFS 2.3.7 binary is statically linked; only the optional patched build needs glibc ≥ 2.39), `/dev/fuse` and `fusermount3`, Python 3.11+, and an S3-compatible bucket that supports conditional writes (`If-Match` / `If-None-Match`). Cloudflare R2 does.

```bash
git clone https://github.com/xgluko/keelstate.git && cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh            # installs keelstate and pinned ZeroFS 2.3.7 (SHA-256 verified)

export GRAIL_R2_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export GRAIL_R2_BUCKET="<BUCKET>"
export AWS_ACCESS_KEY_ID="<ACCESS_KEY_ID>"
export AWS_SECRET_ACCESS_KEY="<SECRET_ACCESS_KEY>"
export ZEROFS_PASSWORD="<DATASET_ENCRYPTION_PASSWORD>"   # high-entropy random password, at least 8 characters, no '$'

cat > keelstate.json <<'JSON'
{"schema_version": 1, "host_id": "host-a", "r2": {"prefix": "keelstate/v1", "region": "auto"}}
JSON

keelstate preflight --config keelstate.json --dataset my-agent --json
keelstate promote   --config keelstate.json --dataset my-agent --json   # mounts the dataset read-write
# ... the agent reads and writes files under the reported data_path ...
keelstate flush     --config keelstate.json --dataset my-agent --json   # durability barrier
keelstate unmount   --config keelstate.json --dataset my-agent --json
```

Secrets are read from the environment. Configuration environment variables keep the `GRAIL_` prefix from the development codename. `keelstate` can also resolve `pass://` references through a Proton Pass wrapper (`--env-file`), but that is optional.

### Try the demo

```bash
demo/takeover-failback-demo.sh
```

It starts a local S3 server with `rclone serve s3` (or uses `DEMO_S3_ENDPOINT`, for example MinIO or an R2 canary bucket), runs two simulated hosts through promote, takeover, stale-writer fencing and failback, and prints `DEMO PASS`. See [demo/README.md](demo/README.md).

## Fleet mode

Fleet mode replicates agents' local folders to object storage and handles standby takeover and failback. It is the mode used in production.

```bash
mkdir -p ~/.config/keelstate
cp examples/fleet-primary-config.json ~/.config/keelstate/config.json   # edit endpoint, bucket and mount_root
cp examples/fleet-manifest.json ~/.config/keelstate/manifest.json       # list each dataset's source folders

python3 fleet/keelstate-watch-sync.py --mode once   # one sync pass
fleet/keelstate-sync-daemon.sh start                # supervised sync daemon
fleet/keelstate-healthcheck.sh                      # exit 0 when healthy
```

On a standby host, `fleet/keelstate-standby.sh takeover <dataset> --planned --full-verify` takes a dataset over and verifies it. After `fleet/keelstate-standby.sh failback <dataset>`, the primary runs `fleet/keelstate-failover.sh pull-back`, reviews `fleet/keelstate-merge-back.py` (dry-run by default), and resumes the dataset with `fleet/keelstate-sync-daemon.sh resume <dataset> --confirm-merged`. Full guide: [docs/fleet-mode.md](docs/fleet-mode.md).

## Measured results

All numbers below were measured on live Cloudflare R2 on 30–31 December 2026. Full tables and method: [docs/benchmarks.md](docs/benchmarks.md).

| Measurement | Result |
|---|---|
| Planned takeover of a shared dataset on a standby host, with full verification | **18.6 s** total, volume ready after **6.3 s**; 2,143 files and 1 SQLite database verified, 0 errors (one SQLite file differed byte for byte from the live copy, but all table contents matched and both copies passed the integrity check) |
| Failback from standby | **3.9 s**, plus **11.3 s** to pull the copy back to the primary |
| Crash recovery: 5 rounds of `SIGKILL` right after flush, live R2 | **5/5** remounts with identical SHA-256 of all previously written files |
| Warm sync cycle, median Class A (previous engine → current engine → current + patched ZeroFS), n=10 | 7.5 → 5.5 → **4.0** |
| Cold sync cycle, median Class A, n=10 | 27.5 → 27.5 → **23.0** |
| Idle mounted volume, Class B per minute, 61-minute run | stock ZeroFS **96.1**, patched ZeroFS **16.0** (and 0 Class A) |
| First startup sweep of a volume, Class A | stock **282**, patched **26** |
| Production fleet | **35 datasets, 3.15 GB** replicated to R2 |
| Production R2 spend, 01:00–03:35 UTC on 31 Dec (Cloudflare figures) | 1,073 Class A, 6,960 Class B |

## Cost model

Cloudflare R2 free tier per month: 1,000,000 Class A operations, 10,000,000 Class B operations, 10 GB storage. Beyond that: $4.50 per million Class A operations and $0.36 per million Class B operations (billed per started million).

- **Replication mode (what runs in production).** Agents keep writing to local folders; a daemon copies changed datasets to R2 every few minutes and unmounts volumes idle for 10 minutes. Projected monthly use for 35 datasets: about 0.34–0.63 million Class A and 2.3–8.6 million Class B depending on scenario, i.e. **$0/month**. The patched ZeroFS is *not* required to stay in the free tier; it adds headroom.
- **Continuously mounted volumes.** One stock volume mounted all month costs about 4.15 million Class B; one patched volume about 0.69 million. Running all 35 agents directly on mounted volumes would cost roughly **$49/month** on stock ZeroFS or **$5–6/month** on the patched build. Direct-mount mode for a whole fleet therefore needs idle volumes to be unmounted automatically.

Details and assumptions: [docs/benchmarks.md#cost-model](docs/benchmarks.md#cost-model).

## Status / Known issues

- **Experimental ZFS over kernel NBD is unsafe and unsupported.** Disconnect tests suspended pools and left permanent ZFS data/metadata errors, including with a plain local-file NBD backend. `sync_writes=true` does not make kernel-NBD disconnect/reconnect safe; see [the replication findings](docs/experimental/zfs-replication.md).

PITR handover races R-01 through R-04 are fixed in v0.1.2, with regression
coverage in the PITR race and lock-invariant test suites. PITR remains
experimental, off by default, and restore-to-path only; don't rely on it as the
only backup.

- **Experimental history (`keelstate history`).** Off by default for every dataset (`pitr_enabled=false`). When enabled, it stores encrypted snapshots and can list, show, restore and prune them. Restore writes into a new directory (`keelstate history restore --dataset <dataset> --at txg:<N> --to <new-dir>`, or `bin/keelstate-history restore <dataset> ...` from a checkout; the installer does not put `keelstate-history` on `PATH`); to put a snapshot back in place, unmount the dataset and swap the directories manually. In-place `restore --promote` is refused with exit code 2. History needs `cryptography>=51.0.1`, and pruning old snapshots should run daily (`scripts/keelstate-pitr-maintenance.py`).
- **30 s priority lane.** `keelstate cadence --priority` returns a 30 s sync interval for priority datasets, down from 90 s, with a budget guard that lengthens the interval as monthly Class A/B usage approaches the target (half of the R2 free tier by default). The 30 s interval assumes the patched ZeroFS build; on stock ZeroFS with the daily sweep the safe minimum is about 73–87 s. The fleet sync daemon (`fleet/keelstate-watch-sync.py`) takes the priority-dataset interval, debounce and max dirty age from `keelstate cadence --priority` (30 s by default, stretched by the budget guard). If cadence exits 7 (hard budget limit), priority datasets are not synced until it admits them again. If cadence is unavailable or returns no usable answer, the daemon falls back to 90 s. `--priority-interval-secs` sets a fixed interval instead, and `--no-priority-cadence` keeps the fixed 90 s.
- **Experimental stale-read shortening.** By default (`fencing_poll_secs=0`) a writer that lost ownership is stopped through ZeroFS log fencing; in single live runs on R2 the old writer's read failed 16.4–20.0 s after takeover. Setting `fencing_poll_secs` above 0 turns on experimental lease polling that shortens stale reads to about 7 s. It is off by default and has known issues listed in [docs/known-issues.md](docs/known-issues.md).
- **Opt-in SQLite WAL lane.** `keelstate sqlite-lane` ships SQLite WAL changes to object storage and is off unless `--enable-sqlite-lane` or `sqlite_lane.enabled=true` is set. In a live R2 run after the fail-closed fixes (1 transaction/s, 5 s interval) it used 700 Class A and 660 Class B per hour (660 Class A in steady state); across 5 `SIGKILL` trials the RPO median was 4.01 s and the maximum 4.76 s, and all 5 restored databases passed `integrity_check`.
  Each database needs a unique ID within its dataset. The default is the basename. For duplicate basenames or names outside `[A-Za-z0-9._-]+`, supply a distinct `--db-id` on every lane command. The IDs `.` and `..` are reserved. To access a legacy backup of `sales 1.db`, specify its old stored ID explicitly (`--db-id sales_1.db`). Verify which database owns that history before resuming shipping or running GC.
- **Testing with the patched engine.** The suites `test_m8_codex_default`, `test_m8_fencing`, `test_m8_unreconciled_rollback`, `test_m8_v010_default` and `test_orphan_deletion` run locally against the patched ZeroFS build (`bin/zerofs-patched`); in CI they are explicitly skipped when that build is missing, because it is not distributed in v0.1.2.

More detail: [docs/known-issues.md](docs/known-issues.md) and [Limitations](#limitations).

## ZFS: where it stands

- **Today.** Keelstate stores data through ZeroFS. The default path uses no ZFS. Opt-in point-in-time recovery uses a ZFS-inspired uberblock ring for snapshot history.
- **Experimental and unsupported.** The [userspace `zfs-fuse` proof of concept](docs/experimental/zfs-over-nbd.md) verified 203/203 snapshot checksums after a clean export and restart. The [kernel OpenZFS test (PR #9)](https://github.com/xgluko/keelstate/pull/9) passed stale-writer fencing but failed mid-write recovery: the live dataset would not mount after reimport and scrub found 496 errors. Follow-up [disconnect tests (PR #13)](https://github.com/xgluko/keelstate/pull/13) recorded pool suspension and permanent errors in 5/5 accumulated trials against a plain local-file NBD backend. The kernel NBD disconnect path is unsafe; do not treat reconnect, `sync_writes=true`, or a clean reimport as a durability guarantee.
- **SLOG experiment guidance only.** If conducting a disposable experiment, the current recommendation is DRBD protocol C under the SLOG, `on-no-data-accessible=suspend-io`, and external fencing. Do not permit Solo or fallback acknowledgements. A plain degraded log mirror acknowledged 50/50 fsync calls while its peer was offline and both block counters stayed unchanged. Full evidence and limits: [ZFS crash recovery and replication](docs/experimental/zfs-replication.md).
- **Research.** The [native object-store vdev proposal](docs/roadmap.md#native-object-store-vdev-openzfs-master--delphix-dose-port) would port Delphix DOSE to OpenZFS master. A single-writer Linux prototype is estimated at 17–29 engineer-weeks with an independent agent, or 12–21 if the Rust agent’s license permits reuse. Reuse rights remain unconfirmed.

## Limitations

- **Replication, not direct mount, is the production mode today.** Agents write to local folders and copies reach R2 within minutes, so a sudden loss of the primary can lose the changes made since the last sync.
- **Failover is operator-initiated.** A standby watcher can report that the primary is down, but it does not promote anything by itself.
- **Live mounts are slow for durable writes.** In a live-mount pilot, a SQLite WAL commit with `synchronous=FULL` took 681.5 ms p50 on a mounted ZeroFS volume over R2, against 0.12 ms p50 on local disk, and each durable write cost about 8.6 Class A requests. This is why production uses replication from local folders.
- **Single writer per dataset.** SlateDB, which ZeroFS uses, allows one writer. There are no shared read-write volumes.
- **Stale reads.** A writer that lost ownership can keep serving reads of its cached view until its next manifest poll: up to about 30 s with `--cost-tuning` (measured 25.0–25.4 s, n=2, with a 30 s poll interval); stock ZeroFS polls every 5 s.
- **Fencing return codes differ by direction.** A stale writer is rejected, but in one direction the flush returned `rc=6 not_mounted` instead of `rc=4 fenced`. Treat both as "fenced".
- **Standby capacity.** In the reference deployment one standby mounted at most 10 datasets at once and another at most 4, out of 35.
- **Orphan segment deletion** was verified in milestone 8 with a real sealed orphan segment: it was deleted on both stock and patched ZeroFS, locally and on live R2, while live segments were kept (one segment per case).
- **Platform.** Linux x86-64. The official ZeroFS 2.3.7 binary is statically linked. The optional patched ZeroFS build is dynamically linked and needs glibc ≥ 2.39 (Debian 13, Ubuntu 24.04 or newer).

## Changes on main for 0.1.3

- `keelstate reconcile --autostart` restarts independent datasets concurrently; see [After a host restart or replacement](docs/failover-runbook.md#after-a-host-restart-or-replacement).
- `keelstate sweep-orphans` is a manual, opt-in command for removing unreferenced storage segments; see [Orphan segment sweeper](docs/orphan-sweeper.md).
- Experimental PITR restores and pruning retain the `v0.1.2` storage format; see [PITR behavior on main](docs/examples.md#pitr-behavior-for-013).

An experimental Rust port is available at [xgluko/keelstate-rs](https://github.com/xgluko/keelstate-rs). The commands in this documentation refer to the Python implementation.

## Documentation

- [docs/orphan-sweeper.md](docs/orphan-sweeper.md): opt-in removal of orphan segments and its safety checks
- [docs/quickstart.md](docs/quickstart.md): tested local demo and real S3 setup
- [docs/troubleshooting.md](docs/troubleshooting.md): exit codes, install, FUSE, S3 and mount issues
- [docs/fleet-mode.md](docs/fleet-mode.md): fleet replication daemon, standby takeover, pull-back and merge-back
- [docs/architecture.md](docs/architecture.md): components, epoch protocol, sync profiles, cost controls
- [docs/failover-runbook.md](docs/failover-runbook.md): planned failover, emergency failover, failback, exit codes
- [docs/benchmarks.md](docs/benchmarks.md): measurements, method, cost model
- [docs/comparison.md](docs/comparison.md): how Keelstate compares with backup, sync, replication and platform alternatives
- [docs/known-issues.md](docs/known-issues.md): known issues and experimental features in v0.1.2
- [docs/experimental/zfs-replication.md](docs/experimental/zfs-replication.md): kernel NBD disconnect and SLOG findings (experimental, unsupported)
- [How we built Keelstate](https://xgluko.github.io/keelstate/blog/how-we-built-keelstate/): the problem, design, failover drill, benchmarks and limitations
- [SECURITY.md](SECURITY.md): threat model, secret handling, reporting
- [CHANGELOG.md](CHANGELOG.md)

## License

Keelstate's own code is open source under the [MIT License](LICENSE) (`MIT`). ZeroFS is a separate program under the GNU AGPL-3.0; the optional patch in `patches/` modifies ZeroFS and is therefore AGPL-3.0 as well ([patches/LICENSE.AGPL-3.0](patches/LICENSE.AGPL-3.0)). See [NOTICE](NOTICE).
