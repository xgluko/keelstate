"""Shared setup for cost experiments that compare stock and optional patched ZeroFS."""
import argparse
import io
import json
import os
import sys
import subprocess
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATCHED = ROOT / "bin" / "zerofs-patched"
STOCK = ROOT / "bin" / "zerofs"

def setup():
    parser = argparse.ArgumentParser(description=os.path.basename(sys.argv[0]))
    parser.add_argument("--require-patched", action="store_true",
                        help="fail if the optional patched ZeroFS build is missing")
    parser.add_argument("--report", help="write the JSON report to this path")
    args = parser.parse_args()
    if not (STOCK.is_file() and os.access(STOCK, os.X_OK)):
        raise SystemExit(f"Missing or non-executable stock ZeroFS at {STOCK}")
    present = os.path.lexists(PATCHED)
    if present:
        if not (PATCHED.is_file() and os.access(PATCHED, os.X_OK)):
            raise SystemExit(f"Patched ZeroFS is a broken symlink or is not executable: {PATCHED}")
        return args, True
    required = args.require_patched or os.environ.get("KEELSTATE_REQUIRE_PATCHED") == "1"
    if required:
        raise SystemExit(f"Required patched ZeroFS is missing: {PATCHED}")
    message = (f"{PATCHED} is absent; running stock ZeroFS checks only. "
               "Build the optional patched engine from patches/ to run patched checks.")
    print(f"[SKIP] patched ZeroFS checks: {message}", flush=True)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::notice title=Patched ZeroFS checks skipped::{message}", flush=True)
    return args, False


def save_report(args, report):
    if args.report:
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"Wrote report to {args.report}")


class Baseline:
    """Extract the pinned v0.1.2 controller without requiring a neighboring checkout."""
    COMMIT = "1ed285d6bc3b289056a6d6ee603afea566d22612"

    def __enter__(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="keelstate-baseline-")
        try:
            full = resolve_baseline()
            data = subprocess.run(
                ["git", "-C", str(ROOT), "archive", "--format=tar", full, "bin", "lib"],
                capture_output=True, timeout=60,
            )
            if data.returncode:
                raise RuntimeError("Cannot extract baseline: " + data.stderr.decode(errors="replace"))
            with tarfile.open(fileobj=io.BytesIO(data.stdout)) as archive:
                destination = Path(self.tmp.name).resolve()
                for member in archive.getmembers():
                    if not member.isfile():
                        continue
                    target = (destination / member.name).resolve()
                    if destination not in target.parents:
                        raise RuntimeError(f"Unsafe archive member: {member.name}")
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with archive.extractfile(member) as src:
                        target.write_bytes(src.read())
                    target.chmod(member.mode & 0o777)
            return str(Path(self.tmp.name) / "bin" / "grailctl")
        except BaseException:
            self.tmp.cleanup()
            raise

    def __exit__(self, *exc):
        self.tmp.cleanup()


def resolve_baseline(prefix=Baseline.COMMIT):
    result = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "--verify", prefix + "^{commit}"],
        capture_output=True, text=True, timeout=30,
    )
    if result.returncode:
        raise RuntimeError(
            f"Keelstate v0.1.2 baseline commit {prefix} is unavailable. "
            "Fetch it with: git fetch --no-tags origin 1ed285d6bc3b289056a6d6ee603afea566d22612 "
            "(or use a full clone)."
        )
    return result.stdout.strip()
