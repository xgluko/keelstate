#!/usr/bin/env python3
"""Score a Keelstate scorecard directory: baseline vs candidate.

usage: score.py DIR [--baseline NAME] [--candidate NAME] [--out FILE]

DIR holds <baseline>-r<N>.json and <candidate>-r<N>.json written by
scorecard.py (or by the older run_pairs.sh). Each file's "runs" rows are pooled.

Rules (unchanged from the 0.1.3 scorecard):
- Regression = candidate median worse than baseline median by more than
  max(2 * MAD_baseline / median_baseline, 3%).
- S3 wire request counts ("_s3_" in the metric name): any increase of the
  candidate median over the baseline median is a regression (zero tolerance).
- Metrics ending in _mb_s or _ops_s are higher-is-better; all others lower-is-better.

Calibration additions (0.1.4), which keep the thresholds above unchanged:
- Paired statistics per metric: within each AB/BA pair the candidate is compared
  with the baseline; the result records the median paired difference, how many
  pairs the candidate was worse/better, and a two-sided sign-test p-value.
- Confirmation: a threshold REGRESSION counts only if the paired median also
  shows the candidate worse and the candidate was worse in more pairs than
  better. Otherwise it is UNCONFIRMED and does not fail the verdict.
- cold_promote_s3_* counts only requests until promote returns, while the stock
  ZeroFS startup sweep continues afterwards. A slower promote lets more sweep
  requests land in that window. Such a flag is SPLIT (not counted) when the
  total cold_plus_sweep_s3_* for the same class did not increase.
- Fewer than --min-pairs (default 10) complete pairs gives INCONCLUSIVE instead
  of GO/NO-GO, because A/A runs with 1-2 pairs flag noise.

Writes a machine-readable verdict (GO / NO-GO / INVALID) to DIR/scorecard.json
unless --out is given, and prints a Markdown table.
"""
import argparse
import glob
import json
import re
import statistics as st
from math import comb
import sys
from pathlib import Path

FLOOR_PCT = 3.0
MAD_MULTIPLIER = 2.0
NON_METRIC_KEYS = {"bytecode_cache"}

MIN_PAIRS = 10
SPLIT_METRICS = {"cold_promote_s3_class_a": "cold_plus_sweep_s3_class_a",
                 "cold_promote_s3_class_b": "cold_plus_sweep_s3_class_b",
                 "cold_promote_s3_delete": "cold_plus_sweep_s3_delete"}

THRESHOLDS = {
    "timing_and_rss": "regression if candidate median is worse by more than max(2*MAD_baseline/median_baseline, 3%)",
    "floor_pct": FLOOR_PCT,
    "mad_multiplier": MAD_MULTIPLIER,
    "wire": "S3 request counts (_s3_): zero tolerance, candidate median > baseline median is a regression",
    "higher_is_better_suffixes": ["_mb_s", "_ops_s"],
    "pooling": "all repeats of a side pooled; medians compared",
    "confirmation": "a threshold REGRESSION counts only if the paired median difference is worse "
                    "and the candidate was worse in more pairs than better; otherwise UNCONFIRMED",
    "startup_sweep_split": "cold_promote_s3_* REGRESSION is SPLIT (not counted) if cold_plus_sweep_s3_* "
                           "for the same class did not increase",
    "min_pairs": MIN_PAIRS,
}


def mad(values, median):
    return st.median([abs(x - median) for x in values])


def load_side(directory, side):
    files = sorted(glob.glob(str(Path(directory) / f"{side}-r*.json")),
                   key=lambda x: [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", x)])
    runs, reports = [], []
    for f in files:
        data = json.loads(Path(f).read_text())
        reports.append(data)
        runs += data["runs"]
    return files, reports, runs


def metric_keys(runs):
    keys = []
    for row in runs:
        for k, v in row.items():
            if k not in NON_METRIC_KEYS and isinstance(v, (int, float)) and not isinstance(v, bool) and k not in keys:
                keys.append(k)
    return keys


def compare(base_runs, cand_runs):
    rows, regressions = [], []
    keys = metric_keys(base_runs)
    cand_only = [k for k in metric_keys(cand_runs) if k not in keys]
    for k in keys:
        a = [r[k] for r in base_runs if k in r]
        b = [r[k] for r in cand_runs if k in r]
        if len(a) != len(base_runs) or len(b) != len(cand_runs):
            rows.append(dict(metric=k, status="MISSING"))
            continue
        ma, mb = st.median(a), st.median(b)
        da, db = mad(a, ma), mad(b, mb)
        higher = k.endswith(("_mb_s", "_ops_s"))
        wire = "_s3_" in k
        # None means "baseline is 0 and candidate is not": an unbounded change.
        delta = (mb - ma) / ma * 100 if ma else (0.0 if mb == 0 else None)
        if delta is None:
            worse_pct = float("-inf") if higher else float("inf")
        else:
            worse_pct = -delta if higher else delta
        thr = max(MAD_MULTIPLIER * da / ma * 100 if ma else 0.0, FLOOR_PCT)
        if wire:
            status = "REGRESSION" if mb > ma else ("BETTER" if mb < ma else "TIE")
            threshold = "wire: any increase"
        else:
            eps = 1e-9 * max(1.0, thr)
            if worse_pct > thr + eps:
                status = "REGRESSION"
            elif -worse_pct > thr + eps:
                status = "BETTER"
            elif delta == 0:
                status = "TIE"
            else:
                status = "NOISE/TIE"
            threshold = round(thr, 4)
        if status == "REGRESSION":
            regressions.append(k)
        rows.append(dict(metric=k, kind="wire" if wire else ("throughput" if higher else "latency_or_rss"),
                         base_median=ma, base_mad=da, cand_median=mb, cand_mad=db,
                         base_values=a, cand_values=b, delta_pct=delta,
                         threshold=threshold, status=status))
    for k in cand_only:
        rows.append(dict(metric=k, status="MISSING", note="reported by candidate only"))
    return rows, regressions


def sign_test_p(worse, better):
    """Two-sided sign test; ties are dropped."""
    n = worse + better
    if n == 0:
        return 1.0
    k = min(worse, better)
    return min(1.0, 2 * sum(comb(n, i) for i in range(k + 1)) / 2 ** n)


def load_pairs(directory, baseline, candidate):
    def by_id(side):
        found = {}
        for f in sorted(Path(directory).glob(f"{side}-r*.json")):
            m = re.search(re.escape(side) + r"-r(\d+)\.json$", f.name)
            if m:
                found.setdefault(int(m.group(1)), []).append(f)
        return found
    fa, fb = by_id(baseline), by_id(candidate)
    pairs, problems = [], []
    for pid in sorted(set(fa) | set(fb)):
        if len(fa.get(pid, [])) != 1 or len(fb.get(pid, [])) != 1:
            problems.append(f"pair {pid}: expected one baseline and one candidate file, got "
                            f"{len(fa.get(pid, []))} and {len(fb.get(pid, []))}")
            continue
        a = json.loads(fa[pid][0].read_text())["runs"]
        b = json.loads(fb[pid][0].read_text())["runs"]
        if not a or not b:
            problems.append(f"pair {pid}: empty runs")
        elif len(a) != len(b):
            problems.append(f"pair {pid}: unequal repeats baseline={len(a)} candidate={len(b)}")
        else:
            pairs.append((pid, a, b))
    return pairs, problems


def paired_stats(pairs, metric):
    higher = metric.endswith(("_mb_s", "_ops_s"))
    diffs, rel = [], []
    for _, a_rows, b_rows in pairs:
        a = [r[metric] for r in a_rows if metric in r]
        b = [r[metric] for r in b_rows if metric in r]
        if not a or not b:
            continue
        x, y = st.median(a), st.median(b)
        d = (x - y) if higher else (y - x)  # positive: candidate worse
        diffs.append(d)
        rel.append(d / x * 100 if x else (0.0 if d == 0 else None))
    worse = sum(1 for d in diffs if d > 0)
    better = sum(1 for d in diffs if d < 0)
    rel_known = [r for r in rel if r is not None]
    return dict(pairs=len(diffs), paired_median_diff=st.median(diffs) if diffs else None,
                paired_median_worse_pct=round(st.median(rel_known), 4) if rel_known else None,
                pairs_candidate_worse=worse, pairs_candidate_better=better,
                pairs_tied=len(diffs) - worse - better, sign_test_p=round(sign_test_p(worse, better), 6))


def apply_confirmation(rows, pairs):
    by_name = {r["metric"]: r for r in rows}
    for r in rows:
        if r["status"] != "MISSING":
            r["paired"] = paired_stats(pairs, r["metric"])
            r["threshold_status"] = r["status"]
    for r in rows:
        if r["status"] == "MISSING":
            continue
        ps = r["paired"]
        if r["status"] != "REGRESSION":
            continue
        paired_worse = ps["paired_median_diff"] is not None and ps["paired_median_diff"] > 0
        consistent = ps["pairs_candidate_worse"] > ps["pairs_candidate_better"]
        if not (paired_worse and consistent):
            r["status"] = "UNCONFIRMED"
            r["note"] = "threshold exceeded on pooled medians, but paired comparison does not confirm it"
            continue
        total = SPLIT_METRICS.get(r["metric"])
        t = by_name.get(total) if total else None
        tp = (t or {}).get("paired") or {}
        total_unchanged = (t is not None and t.get("cand_median") is not None
                           and t["cand_median"] <= t["base_median"]
                           and t.get("base_values") is not None
                           and max(t["cand_values"]) <= max(t["base_values"])
                           and tp.get("pairs_candidate_worse", 1) == 0)
        if total_unchanged:
            r["status"] = "SPLIT"
            r["note"] = (f"startup-sweep split: {total} did not increase "
                         f"({t['base_median']} -> {t['cand_median']}); a slower promote shifts sweep "
                         "requests into the cold_promote window")


def pair_ids(files, side):
    ids = []
    for f in files:
        m = re.search(re.escape(side) + r"-r(\d+)\.json$", Path(f).name)
        ids.append(int(m.group(1)) if m else None)
    return ids


def modules_of(files):
    # bin/__pycache__/grailctl.cpython-313.pyc -> bin/grailctl
    out = set()
    for f in files:
        d, _, name = f.rpartition("/__pycache__/")
        stem = name.split(".")[0]
        # Extensionless launchers are cached as e.g. grailctlcpython-313.pyc (no dot before the tag).
        i = stem.find("cpython-")
        if i > 0:
            stem = stem[:i]
        out.add(d + "/" + stem)
    return out


def cache_consistency(reports_by_side, requested):
    """Check that every recorded run saw the requested bytecode-cache state.

    Compares cached-file lists, not just counts. Modules that exist in only one
    tree (a candidate adding lib/new.py) are ignored when comparing sides.
    """
    problems = []
    observed = {}
    file_sets = {}
    for side, reports in reports_by_side.items():
        seen, sets = [], []
        if not reports:
            problems.append(f"{side}: no result files")
        for rep in reports:
            state = rep.get("cache_state")
            if state is None:
                problems.append(f"{side}: run {rep.get('label', '?')} does not record cache_state")
            elif requested and state != requested:
                problems.append(f"{side}: run recorded cache_state={state}, expected {requested}")
            for hp, cp in ((rep.get("harness_python"), rep.get("cli_python")),):
                if hp and cp and Path(hp).resolve() != Path(cp).resolve():
                    msg = f"{side}: harness Python {hp} differs from CLI python3 {cp}; cache tags may differ"
                    if msg not in problems:
                        problems.append(msg)
            for row in rep["runs"]:
                bc = row.get("bytecode_cache")
                if bc is None:
                    problems.append(f"{side}: a repeat does not record its bytecode cache")
                    continue
                seen.append(bc["cached_files_before"])
                fb = bc.get("files_before")
                fa = bc.get("files_after")
                if fb is not None and fa is not None and fb != fa:
                    problems.append(f"{side}: bytecode cache changed during a run")
                elif bc["cached_files_before"] != bc["cached_files_after"]:
                    problems.append(f"{side}: bytecode cache changed during a run "
                                    f"({bc['cached_files_before']} -> {bc['cached_files_after']})")
                if requested == "nocache" and bc["cached_files_before"]:
                    problems.append(f"{side}: nocache requested but {bc['cached_files_before']} cached files present")
                if requested == "cached" and not bc["cached_files_before"]:
                    problems.append(f"{side}: cached requested but no cached files present")
                if fb is not None:
                    sets.append((modules_of(fb), bc.get("source_modules")))
                elif requested == "cached":
                    problems.append(f"{side}: a repeat does not record its cached-file list")
        observed[side] = sorted(set(seen))
        file_sets[side] = sets
    if requested == "cached":
        for side, sets in file_sets.items():
            for mods, sources in sets:
                if sources is None:
                    problems.append(f"{side}: cached modules cannot be checked against the tree's sources")
                elif mods != set(sources):
                    problems.append(f"{side}: cached modules {sorted(mods)} differ from the tree's sources {sources}")
            if len({frozenset(m) for m, _ in sets}) > 1:
                problems.append(f"{side}: cached modules differ between repeats")
    return observed, problems


def score_dir(directory, baseline="baseline", candidate="candidate", requested=None, min_pairs=MIN_PAIRS):
    fa, ra, A = load_side(directory, baseline)
    fb, rb, B = load_side(directory, candidate)
    result = dict(schema="keelstate-scorecard-verdict/1", baseline=baseline, candidate=candidate,
                  n_baseline=len(A), n_candidate=len(B), thresholds=dict(THRESHOLDS, min_pairs=min_pairs),
                  baseline_files=[Path(f).name for f in fa], candidate_files=[Path(f).name for f in fb])
    if not A or not B:
        result.update(verdict="INVALID", reason="missing runs for one or both sides", metrics=[], regressions=[])
        return result
    rows, _ = compare(A, B)
    pairs, pair_problems = load_pairs(directory, baseline, candidate)
    apply_confirmation(rows, pairs)
    regressions = [r["metric"] for r in rows if r["status"] == "REGRESSION"]
    incomplete = list(pair_problems)
    if len(A) != len(B):
        incomplete.append(f"unequal repeat counts: {baseline}={len(A)} {candidate}={len(B)}")
    ids_a, ids_b = pair_ids(fa, baseline), pair_ids(fb, candidate)
    if ids_a != ids_b:
        incomplete.append(f"pair ids differ: {baseline}={ids_a} {candidate}={ids_b}")
    missing = [r["metric"] for r in rows if r["status"] == "MISSING"]
    if missing:
        incomplete.append("metrics missing from some repeats: " + ", ".join(missing))
    if not rows:
        incomplete.append("no numeric metrics")
    states = {rep.get("cache_state") for rep in ra + rb if rep.get("cache_state") is not None}
    if requested is None and len(states) == 1:
        requested = states.pop()
    observed, problems = cache_consistency({baseline: ra, candidate: rb}, requested)
    if len({rep.get("cache_state") for rep in ra + rb if rep.get("cache_state") is not None}) > 1:
        problems.append("runs recorded different cache states")
    result.update(cache_state=requested or "unrecorded", cache_observed_files=observed,
                  n_pairs=len(pairs), min_pairs=min_pairs,
                  unconfirmed=[r["metric"] for r in rows if r["status"] == "UNCONFIRMED"],
                  split=[r["metric"] for r in rows if r["status"] == "SPLIT"],
                  cache_problems=problems, metrics=rows, regressions=regressions,
                  n_metrics=len(rows), n_regressions=len(regressions))
    problems = incomplete + problems
    result["incomplete"] = incomplete
    if problems:
        result["verdict"] = "INVALID"
    elif len(pairs) < min_pairs:
        result["verdict"] = "INCONCLUSIVE"
        result["reason"] = f"{len(pairs)} complete pairs, minimum {min_pairs}"
    else:
        result["verdict"] = "NO-GO" if regressions else "GO"
    return result


def markdown(result):
    lines = [f"cache_state={result.get('cache_state')} n baseline={result['n_baseline']} candidate={result['n_candidate']}",
             f"| Metric | {result['baseline']} median (MAD) | {result['candidate']} median (MAD) | Delta | Threshold | Paired worse/better | Status |",
             "|---|---:|---:|---:|---:|---:|---|"]
    for r in result["metrics"]:
        if r["status"] == "MISSING":
            lines.append(f"| {r['metric']} | | | | | | MISSING |")
            continue
        thr = r["threshold"] if isinstance(r["threshold"], str) else f"{r['threshold']:.2f}%"
        delta_s = "n/a" if r["delta_pct"] is None else f"{r['delta_pct']:+.2f}%"
        ps = r.get("paired") or {}
        paired = f"{ps.get('pairs_candidate_worse', '')}/{ps.get('pairs_candidate_better', '')}"
        lines.append(f"| {r['metric']} | {r['base_median']:.2f} ({r['base_mad']:.2f}) | "
                     f"{r['cand_median']:.2f} ({r['cand_mad']:.2f}) | {delta_s} | {thr} | {paired} | {r['status']} |")
    lines.append(f"metrics={result.get('n_metrics', 0)} regressions={result.get('n_regressions', 0)} "
                 f"pairs={result.get('n_pairs')} verdict={result['verdict']}")
    if result.get("reason"):
        lines.append(f"reason: {result['reason']}")
    for key in ("unconfirmed", "split"):
        if result.get(key):
            lines.append(f"{key}: " + ", ".join(result[key]))
    for p in result.get("cache_problems", []):
        lines.append(f"problem: {p}")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir")
    ap.add_argument("--baseline", default="baseline")
    ap.add_argument("--candidate", default="candidate")
    ap.add_argument("--cache-state", choices=("cached", "nocache"), default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--min-pairs", type=int, default=MIN_PAIRS)
    args = ap.parse_args()
    result = score_dir(args.dir, args.baseline, args.candidate, args.cache_state, args.min_pairs)
    out = Path(args.out) if args.out else Path(args.dir) / "scorecard.json"
    out.write_text(json.dumps(result, indent=1, allow_nan=False) + "\n")
    print(markdown(result))
    return 0 if result["verdict"] == "GO" else 1


if __name__ == "__main__":
    sys.exit(main())
