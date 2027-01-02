#!/usr/bin/env python3
"""Reproducible Keelstate release scorecard: baseline vs candidate, AB/BA interleaved.

Example (from the repository root):
  python3 bench/scorecard.py --baseline ../v0.1.3 --candidate . \
      --cache-state cached --pairs 10 --out bench-results/cached

Both trees are put into the same Python bytecode-cache state (--cache-state)
immediately before every run, and the state is recorded in every result file and
in summary.json. Odd pairs run baseline then candidate, even pairs candidate then
baseline. Runs are sequential (one benchmark at a time).

Requires Linux with /dev/fuse, rclone (local S3) and stock ZeroFS 2.3.7.
"""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import tempfile
from contextlib import suppress
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cachestate  # noqa: E402
import score  # noqa: E402

SIDES = ("baseline", "candidate")


def find_zerofs(explicit):
    if explicit:
        return Path(explicit)
    env = os.environ.get("KEELSTATE_ZEROFS") or os.environ.get("GRAIL_ZEROFS_BIN")
    if env:
        return Path(env)
    found = shutil.which("zerofs")
    if found:
        return Path(found)
    return Path.home() / ".local/share/keelstate/bin/zerofs"


def git_rev(tree):
    try:
        out = subprocess.run(["git", "-C", str(tree), "describe", "--tags", "--always", "--dirty"],
                             capture_output=True, text=True, timeout=10)
        return out.stdout.strip() or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def tool_version(path, *args):
    try:
        out = subprocess.run([str(path), *args], capture_output=True, text=True, timeout=10)
        return (out.stdout or out.stderr).strip().splitlines()[0]
    except Exception:
        return None


def pair_order(pair):
    return list(SIDES) if pair % 2 == 1 else list(reversed(SIDES))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--baseline", type=Path, required=True, help="baseline Keelstate tree")
    ap.add_argument("--candidate", type=Path, required=True, help="candidate Keelstate tree")
    ap.add_argument("--cache-state", choices=cachestate.STATES, required=True,
                    help="bytecode-cache state applied identically to both trees before every run")
    ap.add_argument("--pairs", type=int, default=10, help="AB/BA pairs (default 10)")
    ap.add_argument("--repeats", type=int, default=1, help="measured repeats per run (default 1)")
    ap.add_argument("--warmup", type=int, default=0, help="untimed warmups per run (default 0)")
    ap.add_argument("--out", type=Path, required=True, help="output directory")
    ap.add_argument("--zerofs", type=Path, default=None,
                    help="stock ZeroFS binary (default: $KEELSTATE_ZEROFS, PATH, ~/.local/share/keelstate/bin/zerofs)")
    ap.add_argument("--rclone", type=Path, default=None, help="rclone binary (default: PATH)")
    ap.add_argument("--timeout", type=int, default=300, help="seconds per benchmark run")
    ap.add_argument("--nice", type=int, default=10, help="niceness for benchmark runs (default 10)")
    ap.add_argument("--score-only", action="store_true", help="only (re)score an existing --out directory")
    ap.add_argument("--min-pairs", type=int, default=score.MIN_PAIRS,
                    help=f"complete pairs required for GO/NO-GO; fewer gives INCONCLUSIVE (default {score.MIN_PAIRS})")
    args = ap.parse_args()

    out = args.out.resolve()
    if args.score_only:
        if not out.is_dir():
            ap.error(f"no such directory {out}")
        return finish(out, args.cache_state, args.min_pairs)
    if out.exists() and any(out.iterdir()):
        ap.error(f"output directory {out} is not empty; use a new directory so old runs are not pooled")
    out.mkdir(parents=True, exist_ok=True)

    if args.pairs < 1 or args.repeats < 1 or args.warmup < 0:
        ap.error("--pairs and --repeats must be positive, --warmup nonnegative")
    trees = {s: getattr(args, s).resolve() for s in SIDES}
    for s, t in trees.items():
        if not os.access(t / "bin/keelstate", os.X_OK):
            ap.error(f"{s}: missing executable {t / 'bin/keelstate'}")
    zerofs = find_zerofs(args.zerofs).resolve()
    rclone = Path(args.rclone) if args.rclone else (Path(shutil.which("rclone")) if shutil.which("rclone") else None)
    for name, p in (("zerofs", zerofs), ("rclone", rclone)):
        if p is None or not os.access(p, os.X_OK):
            ap.error(f"missing executable {name}: {p}")
    if not Path("/dev/fuse").exists():
        ap.error("requires /dev/fuse")

    manifest = dict(
        schema="keelstate-scorecard-run/1",
        started=dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        cache_state=args.cache_state,
        cache_state_policy="applied identically to both trees immediately before every run; "
                           "benchmark processes run with PYTHONDONTWRITEBYTECODE=1 so the state does not change",
        interleaving="AB/BA: odd pairs baseline,candidate; even pairs candidate,baseline",
        pairs=args.pairs, repeats_per_run=args.repeats, warmup_per_run=args.warmup,
        order=[],
        trees={s: dict(path=str(t), revision=git_rev(t)) for s, t in trees.items()},
        zerofs=dict(path=str(zerofs), version=tool_version(zerofs, "--version")),
        rclone=dict(path=str(rclone.resolve()), version=tool_version(rclone, "version")),
        python=platform.python_version(), python_cache_tag=sys.implementation.cache_tag,
        platform=platform.platform(), cpu_count=os.cpu_count(),
        loadavg_start=list(os.getloadavg()), thresholds=score.THRESHOLDS, runs=[], failures=[])
    nice = ["nice", "-n", str(args.nice)] if shutil.which("nice") else []

    for pair in range(1, args.pairs + 1):
        order = pair_order(pair)
        manifest["order"].append(dict(pair=pair, order=order))
        for position, side in enumerate(order, 1):
            tree = trees[side]
            applied = cachestate.apply(tree, args.cache_state)
            label = f"{side}-r{pair}"
            result = out / f"{label}.json"
            if result.exists():
                result.unlink()
            started = dt.datetime.now().astimezone().isoformat(timespec="seconds")
            load = list(os.getloadavg())
            cmd = nice + [sys.executable, str(HERE / "workload.py"), "--repo", str(tree),
                          "--zerofs", str(zerofs), "--rclone", str(rclone.resolve()),
                          "--out", str(result), "--label", label,
                          "--repeats", str(args.repeats), "--warmup", str(args.warmup),
                          "--cache-state", args.cache_state]
            with (out / "run.log").open("a") as log:
                log.write(f"[{started}] pair={pair} side={side} position={position} "
                          f"cache={args.cache_state} cached_files={applied['cached_files']} load={load}\n")
                log.flush()
                proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    rc = proc.wait(timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    rc = "timeout"
                    # SIGTERM lets workload.py unmount and stop its ZeroFS/rclone children.
                    with suppress(ProcessLookupError):
                        os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        with suppress(ProcessLookupError):
                            os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait()
                    log.write(f"timeout pair={pair} side={side}; leftover processes were cleaned by the workload\n")
            entry = dict(pair=pair, side=side, position=position, label=label, started=started,
                         loadavg=load, cache_state=args.cache_state,
                         cached_files_applied=applied["cached_files"], returncode=rc,
                         result=result.name if result.exists() else None)
            manifest["runs"].append(entry)
            if rc != 0 or not result.exists():
                manifest["failures"].append(entry)
            print(f"pair {pair} {side} rc={rc} cache={args.cache_state}", file=sys.stderr, flush=True)

    manifest["finished"] = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    manifest["loadavg_end"] = list(os.getloadavg())
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    return finish(out, args.cache_state, args.min_pairs)


def finish(out, state, min_pairs=score.MIN_PAIRS):
    verdict = score.score_dir(out, "baseline", "candidate", state, min_pairs)
    manifest_path = out / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        verdict["run"] = {k: manifest.get(k) for k in (
            "started", "finished", "interleaving", "order", "pairs", "repeats_per_run", "warmup_per_run",
            "trees", "zerofs", "rclone", "python", "python_cache_tag", "platform", "cpu_count",
            "loadavg_start", "loadavg_end", "cache_state_policy")}
        verdict["run"]["runs"] = manifest.get("runs")
        verdict["failures"] = manifest.get("failures", [])
        if verdict["failures"]:
            verdict["verdict"] = "INVALID"
            verdict["reason"] = "one or more benchmark runs failed"
    # Per-phase S3 request counts, for convenience (also present in metrics rows).
    verdict["s3_request_counts"] = {
        r["metric"]: dict(baseline_median=r.get("base_median"), candidate_median=r.get("cand_median"),
                          status=r["status"])
        for r in verdict["metrics"] if "_s3_" in r["metric"]}
    (out / "summary.json").write_text(json.dumps(verdict, indent=1, allow_nan=False) + "\n")
    (out / "scorecard.json").write_text(json.dumps(verdict, indent=1, allow_nan=False) + "\n")
    print(score.markdown(verdict))
    print(f"wrote {out / 'summary.json'}")
    return 0 if verdict["verdict"] == "GO" else 1


if __name__ == "__main__":
    sys.exit(main())
