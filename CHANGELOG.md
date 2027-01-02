# Changelog

All notable changes to Keelstate are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]
- Fixed: `scripts/install-keelstate.sh` now installs `lib/backends/` and `tools/ks_migrate/`, so the installed `grailctl` can run the ZFS backend (`promote --backend zfs`, `zfs-profile`, `zfs-doctor`, `zfs-dedup-advisor`, `zfs-tune`, `zfs-migrate`).
- Fixed: in-place ZFS restore (`history restore --promote`) copies the locally set properties of the previous dataset (profile properties and `org.keelstate:*` identity) to the restored dataset.
- Fixed: two `grailctl replicate` runs in the same second no longer fail with "dataset already exists"; the snapshot name gets a `-r2`, `-r3`, ... suffix.
- `grailctl --help` lists `zfs-doctor`, `zfs-dedup-advisor`, `zfs-migrate` and `zfs-tune`.
- Docs: `docs/zfs-backend.md` corrected for encryption being on by default, required `history snapshot --source`, restore destinations and experimental in-place restore, the `default` profile id, the destination parent for replication, mixed S3/ZFS fleets, and reverse ZFS-to-S3 migration.
- Fixed: retrying bot onboarding checks the owner and epoch saved in the pending journal and remounts with `--expect-epoch`; it stops without promoting if the owner or epoch changed or no fence was recorded.
- Fixed: `keelstate-roster-sync.py` now onboards bots resumably. It adds the PITR entry to the primary config, promotes each uninitialized dataset once with `--expect-epoch 0`, checks local ownership and mount health, and publishes the manifest only after seeding succeeds. A failed run keeps a `.pending.json` journal; a retry resumes without a second promote and rescans agent-data sources that appeared after the first attempt. Each new dataset is unmounted after its seed, so a batch larger than the mount limit can finish, and a retry remounts it. Configs whose `datasets` is a list and ZFS-backed datasets (status mapped from `owner_record`) are supported. New options: `--config`, `--work-dir BOT_UUID=PATH`, `--workspace-root`, `--backup-dir`, `--daemon-ctl`. A one-shot `keelstate-watch-sync.py --mode once` now exits 1 when a dataset is skipped because of backoff, and `--require-mounted` fails a seed whose local mount is lost. Unpublished onboarding mounts are not evicted by the daemon.
- Upgrade: data, PITR snapshots and S3-only configs from `v0.1.3` remain compatible in both directions; see [Upgrading from v0.1.3](docs/examples.md#upgrading-from-v013-to-the-upcoming-014).
- Added: experimental reverse migration from ZFS to S3/ZeroFS, retaining PITR history and saving entries omitted by PITR in an encrypted sidecar (#66).
- Added: mixed S3/ZFS fleets with per-dataset `backend` and `zfs` settings; conflicting ZFS snapshot names get a `-rN` suffix (#67).
- Fixed: orphan sweeper tolerates `zfs-migrate` sidecar objects, and the migration ZeroFS process exits with `zfs-migrate` (#70).
- Fixed: fleet sync daemon — an operator resume of an unmounted dataset whose `known_epoch` was never recorded (for example a legitimate failback) no longer pauses with `local_mount_fenced`. The resume comparison now uses the local registry epoch when no pre-resume `known_epoch` exists, and still accepts only the epoch reconciled by that resume; a later epoch move, a foreign owner, a mounted fenced writer and an unmounted genuine fence (local epoch equal to the remote epoch) still pause.
- Fixed: reverse ZFS-to-S3 migration sidecar verification no longer fails when the old volume contains absolute or outward symlinks (e.g. venv, node_modules); sidecar extraction still rejects traversal names and writes through symlinked parents.
- Security: ZFS backend hardening — validate gate helper pool/scope/commands/recv argv, use private mktemp dir for remote SSH gate helper, block nested destination symlinks in restore while preserving snapshot symlinks, restrict zfs-tune apply/rollback properties and paths with scratch ownership checks, use mkstemp/O_NOFOLLOW for tuner temp and lock files, and sanitize secret environment variables across ZFS subprocesses.

### Fixed
- SQLite lane restore checkpoints an existing destination database before removing its WAL or journal, so a crash during publication leaves either the complete previous database or the restored one. Destinations that are not readable SQLite databases keep a durable undo record of their sidecars.
- SQLite lane shippers without a state file reconcile with remote storage before appending WAL, so newly shipped commits are not left in an older generation.
- Fleet merge-back reports standby symlinks as conflicts instead of deleting the corresponding live files; migrate export keeps the last replicated copy of files or directories replaced by symlinks.
- `zfs-tune plan` uses the dedup advisor's rules (schema 3.0, vendored `dedup_rules.json`) instead of legacy thresholds; the Pareto dominance check is a callable `pareto_front()`.
- `bot-ws` honours `ks_backend_guard` from the config file (`GRAIL_KS_BACKEND_GUARD` still takes precedence).
- `grailctl replicate` without `--snapshot` no longer fails with `NameError` (`datetime` was not imported).

### Changed
- `restore --verify-only` no longer writes a temporary copy of non-SQLite files: each file is hashed and size-checked straight from the decoded, authenticated chunks. SQLite files are still written so `PRAGMA integrity_check` runs on them, and chunk authentication, per-file SHA-256/size, path safety and Merkle checks are unchanged. Restore itself is unchanged.
- `grailctl flush` reuses the pre-flush owner.json read for the flush ack: one owner GET fewer per flush (3 -> 2 requests, measured locally). The If-Match PUT now proves the owner record did not change during the whole flush; a benign ETag change falls back to a fresh read-and-PUT, and a takeover is still reported as fenced.

### Added
- Two more daemon parity vectors: the daemon adopts an epoch moved by its own ambiguous promote when `promote_handover.json` proves it, and pauses when the evidence names another attempt. `docs/parity-matrix-0.1.4.md` and `docs/release-checklist-0.1.4.md` compare Python `4cf6b52` with Rust `0c0c826`.
- `bench/s3_request_count.py`: counts S3 requests per operation (promote, snapshot, flush ack, restore, fleet) against a local `rclone serve s3`, and `--estimate CLASS_A CLASS_B GB` prints a monthly R2 cost estimate at current list prices (storage $0.0185/GB-month).

### Added
- Daemon parity vectors: 20 golden traces of the fleet daemon in `tests/fixtures/daemon-parity/` (deferred PITR, budget halt, fencing, S3 outages, ambiguous promote, idle-epoch resume) as language-neutral JSON that the Rust daemon and other ports can replay. CI checks that the Python daemon reproduces them (`tests/test_daemon_parity_vectors.py`). Format in `docs/daemon-parity-vectors.md`.
- Opt-in native OpenZFS backend (`--backend zfs` or `"backend": "zfs"` in the config; OpenZFS 2.4.5 or newer). The default S3/ZeroFS backend is unchanged, and the backend binding guard (`ks_backend_guard` / `GRAIL_KS_BACKEND_GUARD`) is off by default. Single-node use is supported; multi-host failover is experimental. Includes `grailctl` commands `replicate`, `handover`, `takeover`, `repl-daemon`, `zfs-profile`, `zfs-doctor`, `zfs-dedup-advisor` and `zfs-tune`, and `zfs-migrate` between S3/ZeroFS and ZFS (dry-run by default; `--execute` is experimental, requires `--experimental` and the binding guard; ZFS to S3 execution is experimental). See `docs/zfs-backend.md`.
- Reproducible scorecard harness in `bench/`: baseline-vs-candidate comparisons with AB/BA interleaving, an explicit `--cache-state cached|nocache` applied identically to both trees before every run and recorded in the result JSON, S3 request counts per phase, the 0.1.3 noise thresholds (max(2xMAD, 3%), zero tolerance for S3 request-count increases) and a machine-readable GO/NO-GO/INVALID verdict. `bench/rust_vs_python.py` compares a Rust binary with Python using the shared BENCH v1 workloads and writes dashboard-format metrics. See `bench/README.md`.
- Scorecard calibration: `bench/scorecard.py` records paired statistics (per-pair differences, worse/better pair counts, sign-test p-value). A threshold regression counts only when the paired comparison confirms it (otherwise `UNCONFIRMED`). A `cold_promote_s3_*` increase is reported as `SPLIT` when the `cold_plus_sweep_s3_*` total did not increase, and fewer than 10 complete pairs gives `INCONCLUSIVE` (`--min-pairs`). Pooled thresholds are unchanged.

### Changed
- CI runs `tests/test_resume_idle_epoch.py` and `tests/test_priority_cadence.py`. `tests/test_ci_coverage.py` fails when a `tests/test_*.py` file is neither run in CI nor explicitly excluded with a reason.
- `sweep-orphans --apply` copies each candidate to `<prefix>_grail_meta/<dataset>/orphan-quarantine/` and verifies the copy before DELETE, then rechecks ownership, metadata and references after DELETE. If anything changed, the segment is restored from the copy and the run stops. Later apply runs restore quarantined segments that are missing but referenced again, and expire copies older than the grace period that are still unreferenced. The maintenance-window recommendation stays, because a reference that appears after expiry cannot be restored. Apply runs use more Class A requests per deletion.
- PITR restore of 32 or more files to a supported local Linux filesystem (kernel 5.17 or newer) flushes the staging directory once with `syncfs()` before publication instead of calling `fsync()` on every file. `syncfs()` gives the same durability guarantee as `fsync()` on every file and reports writeback and filesystem sync errors since Linux 5.17; if it is unavailable, the previous per-file synchronization is kept. XFS, overlay, network, FUSE and unknown filesystems, older kernels and other platforms keep the previous synchronization. Verification and restore of large snapshots decode the next window of chunks while the current window is written, with the same integrity checks and error order. The storage format is unchanged.

### Fixed
- Fleet sync daemon: before pausing with `epoch_moved_externally`, the daemon adopts the remote epoch only when durable local evidence proves this host's own promote committed it: `promote_handover.json` names this host, the same backend and a `promote_id` exactly equal to `owner.json`'s `promote_id` (now reported by `status --json` as `r2_promote_id`), the attempt started from the epoch the daemon knows, the volume is not mounted here, and the local registry is either still at the pre-attempt epoch or records this exact promotion. This covers a promote that committed `owner.json` but lost the result to a long storage outage or a killed process. A foreign owner, a different `promote_id`, stale or missing evidence, an inconsistent local state, or a mounted volume still pauses as before.
- `promote`: when the owner.json CAS committed but its response was lost and the following read-back of owner.json also failed, promote returned `rc=5` `epoch_promote_failed` although this host had already advanced the epoch. The next sync-daemon cycle then saw `r2_epoch > known_epoch` and paused the dataset with `epoch_moved_externally`. The read-back is now retried a bounded number of times (4 reads) and the existing `promote_id` match decides the outcome, so a transient read failure no longer hides this host's own commit. A foreign promote seen on read-back is still a conflict (`rc=4`), and if every read-back fails the error is reported as before. The storage format is unchanged.
- Fleet sync daemon: storage outages during promote are recognised by a structured `"transient": true` field that `grailctl promote` now adds when the failure, or one of its causes, is an S3 timeout/network error or a retryable S3 HTTP status (408, 429, 5xx). This covers the PITR ring fence step (`rc=6` `pitr_ring_fence_failed`) and mount failures (`rc=6` `mount_failed`), so such outages during cold recovery of a deferred PITR backlog are not counted toward the dead-mount retry limit. Ring fence refusals, corrupt rings, access denied and fencing (`rc=4`) are not marked and keep their previous handling. Transient promote failures are now logged as `promote_transient_retry` instead of `promote_failed`. A permanent storage failure reported as `rc=5` `epoch_promote_failed` (for example a corrupt owner record) is retried with the existing exponential backoff (capped at 30 minutes) and raises the healthcheck alert `repeated_failures` once `failures` reaches 3.
- Fleet sync daemon: an S3/CAS timeout during cold promote of a deferred PITR backlog is no longer counted toward the dead-mount retry limit. `grailctl promote` reports it as `rc=5` `reason=epoch_promote_failed` with the timeout text only in `error`, so a long storage outage used to pause the dataset with `not_mounted_rc6_retry_exhausted` and it stayed paused after storage recovered. Genuinely dead mounts are still paused after 5 counted attempts, and epoch conflicts (`rc=4`) still pause as before.
- Fleet sync daemon: dead-mount recovery of a deferred PITR snapshot left unmounted by a previous daemon (backlog discovered from `flushed_at`) is now bounded like the `rc=6 not_mounted` case. Repeated failed promote or export attempts, and exports that leave the volume unmounted, pause the dataset with `not_mounted_rc6_retry_exhausted` after 5 attempts instead of retrying forever. Admission deferrals (`rc=7`), transient promote failures and budget pauses are not counted; the counter is persisted across restarts and cleared by a successful snapshot.
- Fleet sync daemon: an operator resume now reconciles `known_epoch` immediately, including for an idle dataset whose source does not change again, instead of waiting for the next dirty sync. The epoch is adopted only when the R2 owner is this host or absent; a foreign owner or a transient status failure leaves `known_epoch` unchanged. `resume_accept_epoch` stays set so a legitimate failback (status reports `fenced` for an unmounted local volume whose registry epoch is older than the remote epoch) is still accepted by the next guarded sync.

### Upgrade & Rollback Notes
- **Rollback to v0.1.3 with a pending operator resume:** The current fleet sync daemon binds an operator resume to the epoch recorded in `resume_epoch` and keeps `resume_accept_epoch` until the volume is mounted or promoted. `v0.1.3` ignores `resume_epoch`. If `resume_accept_epoch` is still set, the older daemon can accept a later epoch that the operator did not approve, when this host owns the dataset or no owner exists. Before rolling back, stop the daemon and check the datasets in its state file (`watch-sync.json` by default). If any dataset still has `resume_accept_epoch`, either complete that resume on the current version by syncing the dataset, or, with the daemon stopped, remove `resume_accept_epoch` and set `paused_reason` to `rollback_pending_resume` for that dataset. After rolling back, check the owner and epoch before resuming it again.

## [0.1.3] - 2027-01-02

> **Rust edition:** [Keelstate Rust v0.1.3](https://github.com/xgluko/keelstate-rs/releases/tag/v0.1.3) ships alongside this release with shared wire format and CLI parity (19.2×–37.4× faster startup, 8.5×–32.0× faster local metadata commands, 1.7×–2.5× faster S3/PITR operations, and 1.7×–6.6× lower Peak RSS).

### Upgrade & Rollback Notes
- `reconcile --autostart` now restarts independent datasets concurrently. Use `--parallel 1` for sequential restarts.
- The storage format is unchanged from `v0.1.2`. Before upgrading or rolling back, flush and unmount all volumes. `v0.1.2` does not support `reconcile --parallel`, `status --fail-on-remote-error` or `sweep-orphans`; remove these from scripts before rolling back.

### Added
- Opt-in `keelstate sweep-orphans` for stock ZeroFS 2.3.7. Disabled by default and dry-run unless `--apply` is given; preserves referenced segments, SlateDB checkpoints, and PITR history (#35).
- Documentation refreshed across quickstart, CLI reference, troubleshooting, and examples for concurrent reconciliation, orphan sweeping, PITR restore/pruning, and v0.1.3 diagnostics (#42).
- Upgrade and rollback integration tests against pinned `v0.1.2`, with and without PITR (#38).

### Changed
- **CLI startup caching:** `bin/grailctl` is now a thin launcher that imports `lib/grailctl_cli.py` so Python caches compiled bytecode; direct `grailctl` startup with warm cache drops from 86.4 ms to 45.0 ms (−48%, 10/10 pairs) with corrupt-cache fallback (#43).
- Hardened `sweep-orphans` with owner and PITR epoch checks, compacted SST change detection, fresh reference checks before each deletion, continuous monthly Class A limits and an optional `--max-class-a` cap. The sweeper checks for `cryptography>=44` before contacting storage (#40).
- PITR restore synchronizes files concurrently on local destinations and decodes large data with up to four workers. Snapshots of workspaces without known SQLite databases detect them while reading each file. History listing and pruning reuse ring verification. Prune reuses verified manifests only when the current listing confirms the same pack ETag. Storage format, encryption and restore durability are unchanged (#39).
- PITR snapshots compress large amounts of new data in parallel and read small files on FUSE concurrently. Verification and restore reuse the downloaded pack containing the manifest (#37).
- `keelstate reconcile --autostart` restarts independent datasets concurrently (up to three by default) on stock ZeroFS 2.3.7, preserving per-dataset locks, ownership checks and output order. Use `--parallel N` (1–8) to set the limit or `--parallel 1` for sequential restarts (#36).
- `promote` gives a clear message when the read-only ZeroFS check finds that the S3 bucket does not exist, without printing the raw log XML. Exit code `5` and reason `ro_password_check_failed` are unchanged (#34).
- `pitr-check` returns exit code `2` when unknown or missing datasets are the only errors (apart from uninitialized datasets), matching the nested result (#34).
- `status` warns on stderr when S3/R2 state is unavailable and adds `--fail-on-remote-error` for a nonzero exit code. Default exit codes are unchanged (#34).
- The CLI warns on stderr about ignored `pitr` configuration and misplaced top-level `pitr_enabled` settings (#34).
- Restoring with an incorrect master key, and automatic snapshots that fail because `cryptography` is missing, now produce actionable diagnostics (#34).
- PITR documentation and CLI messages now specify `cryptography>=51.0.1`, matching `requirements.txt` and `pyproject.toml` (#34).

### Fixed
- Fleet sync daemon: a PITR snapshot deferred by the cadence interval is now completed when the interval expires, before idle or hot-cap unmount, and for datasets left unmounted by a previous daemon. Deferred completion refuses to snapshot a destination left partial by a failed or interrupted export and repairs it through the normal export path, respects priority-cadence budget pauses, bounds retries after `rc=6 not_mounted`, holds retries when the source is empty, keeps pending intent if the registry cannot be read around an export, and resolves the registry directory and list-form datasets like `grailctl` (#44).
- PITR snapshots and restores without the optional `cryptography` package now report `pitr_unavailable` and exit with code `3`, instead of reporting an internal error or an authentication failure (#33).
- PITR snapshots no longer treat a database as a plain file when the SQLite header probe fails (for example EMFILE during parallel detection on FUSE). Resource errors retry detection serially and abort the snapshot if they persist; other read errors abort it. A database detected from its contents in the single-pass path now also excludes its `-wal`/`-shm` sidecars (#41).
- Parallel PITR compression and chunk decoding, and `reconcile` worker sizing, fall back to `os.cpu_count()` when `sched_getaffinity` fails (#41).
- `reconcile --p PATH` again means `--pp-bin PATH`, as before `--parallel` was added (#41).
- Parallel `reconcile --autostart` re-checks Class A headroom (host and per-volume limits) before admitting each concurrent restart (#41).

## [0.1.2] - 2027-01-01

### Upgrade & Rollback Notes
- **Legacy PITR datasets:** After upgrading, run a one-time `grailctl promote` with PITR enabled for each legacy dataset that used PITR on `v0.1.1`, to publish its ring coordination marker. Do not roll these datasets back to `v0.1.1`.
- **Experimental lease mode:** In the experimental lease mode (`fencing_poll_secs > 0`), unmount all volumes before upgrading so that no `v0.1.1` watchdog remains active.
- **Merge usage accounting before rollback:** Before rolling back to `v0.1.1`, stop active workloads and run `grailctl usage` (or another `v0.1.2` command that merges the usage journal, such as `grailctl status`) on every host. `v0.1.1` does not read the separate usage journals, so unmerged requests would be missing from its budget checks.
- **Unmount before upgrading** from `v0.1.1` to `v0.1.2` so no `v0.1.1` writer is active during the first `v0.1.2` takeover.
- **Do not roll PITR datasets back to `v0.1.1`:** `v0.1.1` does not implement `R-01..R-04` ring fencing or `pitr_ring` handover coordination.
- **Rollback security caveat (SEC-03):** Rolling a dataset back and promoting it on `v0.1.1` overwrites `owner.json` with the weaker legacy v1 HMAC password verifier.
- **Storage engine:** `v0.1.2` ships with **stock ZeroFS 2.3.7 only** (ZeroFS C7 experiments are deferred to `0.1.3`). `fsync_4k p50` and `seq_read` are engine-bound on the identical stock ZeroFS binary.

### Added
- Clean-install [Quickstart guide](docs/quickstart.md) and [Troubleshooting guide](docs/troubleshooting.md) verified against isolated fresh-home installs (#14).
- Per-session tmpfs (`0600`) `scrypt` password verification proof and standby `preflight` session warming, eliminating redundant 600k-round PBKDF2 on failback and preflighted standby failover while keeping S3 `owner.json` at 600,000 PBKDF2 rounds (#16).
- Experimental ZFS-over-ZeroFS-NBD prototype and findings (`docs/experimental/zfs-over-nbd.md`, `experiments/zfs_nbd_poc.sh`); off by default and unsupported (#7, #12, #13).
- Stock-ZeroFS PITR handover-race (`tests/test_pitr_r01_r04_races.py`), M9 lock-invariant (`tests/test_m9_lock_invariants.py`), and legacy-ring compatibility (`tests/test_audit_legacy_ring.py`) suites wired into CI (#25, #26, #27, #29).

### Changed
- **Performance (10× AB/BA interleaved vs `v0.1.1` on stock ZeroFS 2.3.7 PGO — 47/47 metrics pass, 0 regressions):**
  - `cold_promote_ms`: **-22.3%** (534.7 → 415.4 ms), S3 Class A **-29.9%** (177 → 124), Class B **-3.9%** (52 → 50) (#15, #16, #24).
  - `handover_warm_ms` (preflighted standby, `fleet/keelstate-failover.sh`): **-21.1%** (456.2 → 359.9 ms), S3 Class B **-2.3%** (89 → 87) (#16, #24).
  - `failback_ms` (returning host): **-20.9%** (458.5 → 362.8 ms), S3 Class B **-2.3%** (89 → 87) (#16, #24).
  - `handover_ms` (cold unpreflighted host): parity within noise (+0.26%, 457.3 → 458.5 ms) despite +100 ms mandatory SEC-03 PBKDF2-600k, S3 Class B **-1.1%** (88 → 87) (#16, #24).
  - `status_ms`: **-35.0%** (118.1 → 76.8 ms); `flush_ms`: **-27.3%** (165.7 → 120.5 ms); `unmount_ms`: **-29.0%** (415.2 → 295.0 ms) (#15, #24).
  - `seq_write_mb_s`: **+22.4%** (58.3 → 71.4 MiB/s); `small_files_ops_s`: **+10.7%** (443.5 → 491.1 ops/s) (#15, #24).
  - `peak_rss_mib`: **-10.7%** (373.8 → 334.0 MiB); `peak_zerofs_rss_mib`: **-9.7%** via Linux `_RJEM_MALLOC_CONF=dirty_decay_ms:100` (#15).
  - `fsync_4k_ms_p50` (+1.10%, NOISE/TIE) and `seq_read_mb_s` (-0.15%, NOISE/TIE) are engine-bound on stock ZeroFS 2.3.7.
  - Per-client S3 HTTP/HTTPS connection reuse, batched per-command usage ledger with live spill-journal visibility, `python3 -S` startup with lazy `site` for `history`, fast-path lifecycle CLI parsing, and tighter readiness/unmount polling (#15, #16, #24, #28).
- Deterministic R10 regression gate in `experiments/run_regressions.py` (#14).

### Fixed
- **Upgrade path and local security (#30):** PITR prune preserves packs referenced by an open `v0.1.1` handover baseline. PITR restore syncs restored files and directories before and after publication. Directory sync failures after state publication are reported as warnings. The local registry is private (`0700`) and a registry owned by another user is refused. Child processes no longer inherit master secrets, S3 credentials, session tokens or volume passwords.
- **PITR handover-race closure (R-01..R-04) & M9 lock invariants:** Pre-CAS and pre-spawn conditional `ring.json` fencing, epoch catch-up, bounded file locks with `LockTimeout`, exact predecessor exit + `mountinfo`/ENOTCONN detach, and positive PITR activation gating so default-off datasets incur 0 extra S3 requests (#25, #26, #27).
- **PITR legacy-ring & crypto compatibility:** Legacy `v0.1.1` `owner.json` without `pitr_ring` performs a one-time `GET ring.json` probe on takeover (fencing if present and caching `pitr_ring` in `owner.json` so subsequent handovers pay 0 extra requests); unknown `owner.json` fields are preserved across promotions; `ring.json` fencing is decoupled from `cryptography`; `pitr-enabled.json` is written only after owner CAS succeeds (#29).
- **Usage metering durability & accounting:** Live batch journals are immediately visible to concurrent budget reads and survive `SIGKILL`, torn batch files are cleaned up under lock, post-rename directory `fsync` failures cannot double-count ledger deltas, and ZOS-29 startup LISTs are accounted (#25, #28).
- **Fleet failover & S3 client edge cases:** Re-read epoch via `status` when `preflight` owner read fails (#22), use an independent connection when the pooled one is busy (#18), honor an installed `urllib` opener (#21), and fall back synchronously if the verifier thread fails (#23).
- **Security (SEC-03):** New password verifiers use salted PBKDF2-HMAC-SHA256 with 600,000 iterations; legacy HMAC verifiers migrate via a read-only ZeroFS password check (#11).
- **Security (SQL-02):** SQLite lane commands reject IDs that would silently share backup history and local state after character replacement; use `--db-id` to select a legacy stored ID explicitly (#8).
- **Security (CLI-01):** Branch export and restore preserve directory symlinks without following them (#9).
- **Security:** Redacted local state details in `inspect` and resolved pre-existing CodeQL alerts (#10, #16).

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
