# Changelog

All notable changes to Keelstate are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- Experimental plan for v0.1.2: real ZFS on a ZeroFS NBD export backed by S3. Proof-of-concept results and limitations are in `docs/experimental/zfs-over-nbd.md`; the prototype script is `experiments/zfs_nbd_poc.sh`. Not supported and off by default.

### Fixed
- SQLite lane commands reject IDs that would silently share backup history and local state after character replacement. Use `--db-id` to select a legacy stored ID explicitly (SQL-02).
- Branch export and restore preserve directory symlinks without following them (CLI-01).
- New password verifiers use salted PBKDF2-HMAC-SHA256 with 600,000 iterations. Existing volumes with HMAC verifiers migrate through a read-only ZeroFS password check (SEC-03).

## [0.1.1] - 2027-01-01

### Added
- Test teardown harness for processes, mounts and temporary directories, with a CI check for orphaned processes (#3).
- Three new ClusterFuzzLite Atheris targets: S3 URLs and XML, SQLite WAL, and PITR manifests, bringing the total to four (#4).
- The article "How we built Keelstate" on the documentation site (#5).

### Fixed
- Security and correctness fixes from the audit (#4):
  - Validate dataset and month path segments, and validate `--dataset` before command dispatch.
  - Reject owner records whose JSON is not an object.
  - Run SQLite `PRAGMA integrity_check` on the reconstructed head database before garbage-collecting older generations.
  - Correctly encode SQLite file URIs and allow restore of valid filenames that start with two dots, while keeping restore paths contained.
  - Make transmitted S3 URLs match the URI signed by SigV4.
  - Count S3 retries against request limits and enforce response byte limits.
  - Make repeated promotions with the same `promote_id` idempotent regardless of `expect_epoch`.
  - Paginate S3 `ListObjectsV2` results in `list_keys()`.
  - Retry `http.client.IncompleteRead` and detect prematurely closed response bodies.

### Known limitations
- PITR remains experimental and off by default. The handover races listed in `docs/known-issues.md` remain open. Fixes for the PITR handover races are planned for v0.1.2.

## [0.1.0] - 2026-12-31

First public release.

### Added
- `keelstate` coordinator with `preflight`, `promote`, `status`, `flush`, `unmount`, `reconcile` and `usage`.
- S3 ownership record with compare-and-swap epoch takeover and stale-writer fencing.
- `bot-ws` workspace manager for ZeroFS mounts, watchdogs and stale-mount cleanup.
- Per-host monthly Class A/B usage ledger with Class A warning and hard limits.
- `default` and `mirror` sync profiles.
- Optional ZeroFS 2.3.7 cost-tuning patch (`--cost-tuning`): paginated segment sweep, longer sweep and GC intervals, slower idle polling, optional skip of the compatibility probe.
- Installer that downloads pinned ZeroFS 2.3.7 and verifies SHA-256.
- Local takeover/failback demo on `rclone serve s3`, MinIO or an R2 canary bucket.
- Fleet tools in `fleet/`: supervised sync daemon (`keelstate-sync-daemon.sh`, `keelstate-watch-sync.py`), copy/verify/rollback (`keelstate-migrate.py`), standby takeover and failback (`keelstate-standby.sh`), primary failover and pull-back (`keelstate-failover.sh`), three-way merge-back (`keelstate-merge-back.py`), roster sync, health check, budget reconciliation and primary liveness watcher. Paths and hosts are configurable.
- Offline regression suite for the fleet tools (`tests/regression/`).
- Documentation: architecture, fleet mode, failover runbook, benchmarks and cost model, comparison.
- Dockerfile and GitHub Actions CI.
- Experimental point-in-time history, `keelstate history` (`list`, `show`, `snapshot`, `restore`, `prune`) and `bin/keelstate-history`, with encrypted copy-on-write snapshots. Off by default (`pitr_enabled=false`). Restore writes into a new directory; in-place `restore --promote` is refused with exit code 2. Daily prune helper: `scripts/keelstate-pitr-maintenance.py`.
- `keelstate cadence`: priority-lane sync interval of 30 s by default (down from 90 s) with a graduated budget guard.
- The fleet sync daemon uses `keelstate cadence --priority` for priority datasets (30 s with the budget guard, pause on exit code 7) and falls back to 90 s if cadence is unavailable.
- Opt-in SQLite WAL-shipping lane, `keelstate sqlite-lane`, with retention GC. Off by default.
- Experimental lease polling (`fencing_poll_secs`) that shortens stale reads from about 25 s to about 7 s. Off by default (`fencing_poll_secs=0`).
- Optional takeover hook.
- UTC month rollover fix in the usage ledger.
- Per-instance runtime files, so fencing one workspace no longer removes the files of a successor on the same host.
- `docs/known-issues.md`.

### Changed
- License of Keelstate's own code: MIT. The ZeroFS patch stays AGPL-3.0.
- The CLI finds ZeroFS in `~/.local/share/keelstate/bin` or on `PATH` when it is not next to the checkout.

### Known limitations
- Production mode is replication from local folders; failover is operator-initiated.
- One writer per dataset; no shared read-write volumes.
- A stale idle writer can serve cached reads until its next manifest poll (up to about 30 s with `--cost-tuning`, measured 25.0–25.4 s).
- Orphan segment deletion was verified in milestone 8 on a real sealed orphan segment (stock and patched ZeroFS, local S3 and live R2).
- PITR is experimental, off by default and restore-to-path only; snapshots can drop out of history under a concurrent or delayed (>30 s) handover. See `docs/known-issues.md`.
- Known P2 fencing issues: residual cases of recognising a displaced predecessor on failback, and a narrow race with a promoter stopped by `SIGSTOP`. See `docs/known-issues.md`.
