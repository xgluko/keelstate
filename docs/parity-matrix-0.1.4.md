# Keelstate 0.1.4 parity matrix

Roadmap 0.1.4 item 3. Compared on 2 Jan 2027 (about 20:40 MSK):

- Python `xgluko/keelstate` `main` `4cf6b52` (#62), plus the two daemon vectors added by the PR that adds this file.
- Rust `xgluko/keelstate-rs` `main` `0c0c826` (#15). Rust `main` has not moved since the 0.1.4 Rust handoff.

Method: source comparison of both heads (search for the behaviour-defining names and reading the surrounding code), PR descriptions of the merged Python PRs, and the Python daemon parity vectors. No differential run of the Rust daemon was made here, because the Rust replayer for the daemon vectors does not exist yet. Rows are therefore based on code reading, not on execution.

Decision values: **fix** (port to Rust before 0.1.4), **document** (difference is acceptable but must be written down), **accept** (no action), **open** (not merged, not part of 0.1.4 yet).

## Daemon behaviour

| Area | Python `4cf6b52` | Rust `0c0c826` | Decision |
|---|---|---|---|
| Deferred PITR completion (#44) | Present | Ported in Rust #12 | accept |
| Dead-mount retry bound for deferred PITR backlog (#49) | `pitr_rc6_retries`, pause `not_mounted_rc6_retry_exhausted` at 5 | Same field and pause reason present | accept, confirm with vector `dead_mount_promote_failures_bounded` |
| Wrapped S3/CAS promote timeouts not counted (#53) | CAS timeout wrapped as rc=5 `epoch_promote_failed` with timeout text is transient | `promote_transient_retry` only for `owner_check_failed` / `ro_password_check_failed` | fix |
| Transient storage marker (#55) | Structured marker at the source | Typed errors exist, marker absent | fix |
| Operator resume reconciles idle `known_epoch` (#51) | `resume_epoch`, `resume_prev_known` bound the resume | Older unbound `resume_accept_epoch` flow | fix, fencing |
| Adopt own ambiguous promote (#59) | Adopts only with `promote_handover.json` proof; `status` fields `r2_promote_id` and `fenced_epoch_lag_only` | Neither status field nor adoption present | fix, fencing |
| Daemon parity vectors (#62) | 20 vectors in `tests/fixtures/daemon-parity/`, CI replay | No replayer | fix (test-only, in keelstate-rs) |

## CLI and storage

| Area | Python | Rust | Decision |
|---|---|---|---|
| Owner read-back after ambiguous CAS (#57) | Up to 4 read-backs, 0.3/0.6/0.9 s backoff, `S3AuthError` not retried | One read-back after an ambiguous PUT | fix |
| Flush owner GET (#61) | Pre-flush owner read reused for the flush ack (3 to 2 requests); fallback on 409/412 | Not checked in detail; request count only, same storage format | accept (performance) |
| `flush --skip-owner-update`, inline `--pitr-*` | Present | Present (Rust #11) | accept |
| Orphan sweeper quarantine (#54) | Copies to `_grail_meta/<dataset>/orphan-quarantine/` before DELETE and restores | Opt-in sweeper deletes without a recovery copy | fix, data safety |
| PITR restore `syncfs` (#50) | `syncfs()` for 32+ files on supported local Linux | Parallel per-file fsync | accept (performance, same durability) |
| Scorecard harness and calibration (#48, #52) | `bench/scorecard.py` | `scripts/bench_vs_python.py` only | accept (tooling) |
| S3 request counter and cost estimate (#61) | `bench/s3_request_count.py --estimate` | Not present | accept (tooling) |
| CI coverage check (#58) | `tests/test_ci_coverage.py` | Not applicable | accept |

## Backends

| Area | Python | Rust | Decision |
|---|---|---|---|
| Native OpenZFS backend | PR #60 is **open, not merged** on 2 Jan 2027. If merged, it is opt-in and Python-only. | Absent | open. Under the "same functionality, same version" rule it cannot be part of 0.1.4 of either implementation unless Rust gets it too; it may ship only behind a clearly marked experimental flag. |

## Storage format

Unchanged by #57 to #62: owner.json CAS epoch fencing, PITR ring fencing and fail-closed checks stay as in 0.1.3. #54 adds quarantine objects.
