# Keelstate scorecard harness

Reproducible benchmarks for Keelstate releases. Two modes:

| script | compares | storage |
|---|---|---|
| `scorecard.py` | a candidate Python tree with a baseline Python tree (release scorecard) | local rclone S3 + stock ZeroFS 2.3.7, FUSE |
| `rust_vs_python.py` | a Rust (or other native) `keelstate` binary with a Python tree, BENCH v1 workloads | local rclone S3 |

Supporting files: `workload.py` (one ZeroFS workload repeat with per-phase S3 request counts and RSS sampling), `cachestate.py` (sets a tree's Python bytecode-cache state), `score.py` (scoring rules and verdict).

All paths are given on the command line or found on `PATH`; nothing depends on a particular machine layout. Benchmarks run sequentially under `nice -n 10`.

## Why the bytecode-cache state matters

Python caches compiled bytecode in `__pycache__`. A tree that already has a warm cache starts faster than the same tree without one. In the first 0.1.3 scorecard a stale `bin/__pycache__` on one side only produced a false `peak_zerofs_rss_mib` regression (+3.59%); with equal cache state, 90 pooled pairs showed no regressions. Published v0.1.2 speedups likewise depend on a warm cache.

The harness therefore takes an explicit `--cache-state`:

- `cached`: delete every `__pycache__`, then precompile `bin/grailctl`, `bin/keelstate`, `bin/bot-ws`, `bin/keelstate-history` and `lib/*.py`. `bin/grailctl` is extensionless and is compiled through `SourceFileLoader`, the way `bin/keelstate` loads it.
- `nocache`: delete every `__pycache__`.

The state is applied identically to both trees immediately before every run. Benchmark processes run with `PYTHONDONTWRITEBYTECODE=1`, so the applied state does not change during a run. The requested state and the number of cached files seen before and after each repeat are written into every result file, and `score.py` marks the verdict `INVALID` if the sides ran with different states or the cache changed during a run.

Report results for both states, or state which one was used.

## Release scorecard: baseline vs candidate

```sh
git worktree add ../keelstate-0.1.3 v0.1.3
for state in cached nocache; do
  python3 bench/scorecard.py --baseline ../keelstate-0.1.3 --candidate . \
      --cache-state "$state" --pairs 10 --out "bench-results/$state"
done
```

Options: `--pairs N` (AB/BA pairs, default 10), `--repeats` and `--warmup` per run (defaults 1 and 0), `--zerofs PATH` (default `$KEELSTATE_ZEROFS`, then `zerofs` on `PATH`, then `~/.local/share/keelstate/bin/zerofs`), `--rclone PATH`, `--timeout`, `--nice`, `--score-only` (rescore an existing output directory).

Requires Linux with `/dev/fuse`, `rclone` and stock ZeroFS 2.3.7. Each repeat takes a few seconds.

Order: odd pairs run baseline then candidate, even pairs candidate then baseline (AB/BA), so drift and background load hit both sides equally.

The output directory must be new or empty, so results from an earlier run are never pooled with the current one. Use --score-only to rescore an existing directory.

Output directory:

- `baseline-rN.json`, `candidate-rN.json`: raw repeats from `workload.py`, including `cache_state` and per-repeat `bytecode_cache`.
- `manifest.json`: cache state and policy, pair order, tree revisions, ZeroFS/rclone/Python versions, load average, per-run status.
- `summary.json` (also `scorecard.json`): machine-readable verdict with `verdict` (`GO`, `NO-GO` or `INVALID`), `cache_state`, observed cache files, `run.order` (AB/BA order), thresholds, every metric with medians, MADs, values, delta and status, `s3_request_counts` per phase, and failed runs.

Exit status is 0 only for `GO`.

### Scoring rules

- Latency and RSS (lower is better) and throughput metrics ending in `_mb_s` or `_ops_s` (higher is better): a regression is a candidate median worse than the baseline median by more than `max(2 * MAD_baseline / median_baseline, 3%)`.
- S3 request counts (metric names containing `_s3_`): zero tolerance; any increase of the candidate median is a regression.
- All repeats of a side are pooled before medians are compared.
- `cold_promote_s3_class_*` counts only requests until `promote` returns; the stock ZeroFS startup sweep continues afterwards and is split between `cold_promote_*` and later phases. Use `cold_plus_sweep_s3_class_*` for the total startup cost.

A self-comparison (same revision on both sides) should give `GO` with 0 regressions, but only with enough pairs on a quiet machine. One or two pairs are dominated by noise, especially in `fsync_4k` percentiles and the startup-sweep split.

### Paired confirmation, startup-sweep split and minimum pairs

The pooled thresholds above are unchanged. Calibration on 0.1.3 (A/A with 10 pairs in both cache states, and A/B against a copy whose `bin/keelstate` sleeps 40 ms before every command) added these rules on top of them:

- **Paired statistics.** Runs are AB/BA pairs, so each metric also gets a paired comparison: the median of the per-pair candidate-minus-baseline differences, the number of pairs in which the candidate was worse or better, and a two-sided sign-test p-value. These are recorded under `paired` in every metric row of `summary.json`.
- **Confirmation.** A threshold `REGRESSION` counts toward the verdict only if the paired median difference is also worse and the candidate was worse in more pairs than better. Otherwise the status is `UNCONFIRMED`, listed in `unconfirmed`, and does not fail the verdict. The status from the pooled thresholds alone is kept as `threshold_status`.
- **Startup-sweep split.** `cold_promote_s3_*` counts only requests until `promote` returns, while the stock ZeroFS startup sweep continues afterwards. A slower `promote` lets more sweep requests land in that window: with the injected 40 ms slowdown, `cold_promote_s3_class_a` rose in both cache states while `cold_plus_sweep_s3_class_a` stayed 281. A `cold_promote_s3_*` regression is reported as `SPLIT` (listed in `split`, not counted) when `cold_plus_sweep_s3_*` for the same class did not increase: pooled median not higher, no higher maximum, and no pair in which the candidate total was higher. If the total increased, both stay regressions.
- **Minimum pairs.** With fewer than 10 complete pairs the verdict is `INCONCLUSIVE` instead of GO/NO-GO, because A/A runs with 1-2 pairs flagged 2-11 noise regressions. `--min-pairs N` changes the minimum; use it only for smoke runs.

Verdicts: `GO`, `NO-GO`, `INCONCLUSIVE`, `INVALID`. The exit status is 0 only for `GO`.

Known limit: S3 counts of some phases occasionally include a background request (for example `handover_s3_class_b` 86-91, `failback_s3_class_a` 21 or 26). With zero tolerance, a median that lands on the higher value is still flagged when it happens in most pairs. Check `base_values` and `cand_values` of a flagged wire metric.

## Rust vs Python

```sh
python3 bench/rust_vs_python.py --python . --rust ../keelstate-rs/target/release/keelstate \
    --cache-state cached --out bench-results/rust-vs-python.json
```

Follows the shared BENCH v1 protocol and `keelstate-rs` `scripts/bench_vs_python.py`:

- Dataset generated with seed 13 (303 files, 9,332,385 bytes). History is seeded by the Python reference: TXG 1, one changed file, TXG 2.
- Workloads: `startup` (`--help`), `history list`, `history restore --at txg:2`, `history snapshot` of the unchanged dataset.
- 3 warmups, then interleaved AB/BA rounds (startup 30, list 20, restore 10, snapshot 10; `--scale` multiplies these, minimum 3).
- Equivalence checks: listed TXGs, restored tree identical to TXG 2 (SHA-256 and modes), snapshot creates a TXG visible to Python.
- S3 request counts per command, exact child Peak RSS of `history restore` (via `wait4`, needs a C compiler), footprint (Python: `bin/` + `lib/` sources; Rust: stripped binary).
- The Python tree is put into `--cache-state` before every Python command; the state is recorded.

The result JSON contains `dashboard_metrics.<lang>.speed` with `startup_ms`, `history_list_ms`, `history_restore_ms`, `history_snapshot_ms`, `peak_rss_mib` and `binary_mib`, the same keys as the `speed` block of the shared README dashboard metrics, plus `speedup_python_over_rust`.

Caveat: on local S3, multi-request restore/snapshot can include TCP delayed-ACK stalls. If both sides issue the same number of requests but one is more than 5x slower on restore while list is not, a note is added; check before claiming a speedup.

PITR commands need `cryptography>=51`. If it is not installed for the default `python3`, pass `--pythonpath DIR` pointing at a directory that contains it.

## Tests

`python3 tests/test_scorecard_harness.py` checks cache-state symmetry, AB/BA order, the scoring rules, cache-state mismatch detection and that the scripts start. CI runs it; benchmarks are not run in CI.
