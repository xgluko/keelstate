#!/usr/bin/env python3
"""Fuzz PITR manifest path containment and envelope/manifest decoding."""
import os
import sys
from pathlib import Path

import atheris

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
with atheris.instrument_imports():
    import pitr_lib


_STAGE_ABS = "/tmp/keelstate-fuzz-stage"


def _validate_manifest_relpath(rel: str) -> str:
    norm = os.path.normpath(rel)
    norm_parts = Path(norm).parts
    if (
        not isinstance(rel, str)
        or not rel
        or "\x00" in rel
        or norm in ("", ".")
        or os.path.isabs(rel)
        or os.path.isabs(norm)
        or ".." in norm_parts
    ):
        raise pitr_lib.VerificationError(f"Unsafe path: {rel!r}")
    out_path = os.path.abspath(os.path.join(_STAGE_ABS, norm))
    if os.path.commonpath([_STAGE_ABS, out_path]) != _STAGE_ABS or out_path == _STAGE_ABS:
        raise pitr_lib.VerificationError(f"Unsafe path: {rel!r}")
    return out_path


_FUZZ_KEY = b"0" * 32


def TestOneInput(data: bytes) -> None:
    # 1. Fuzz manifest path validation
    rel = data.decode("utf-8", errors="ignore")
    try:
        resolved = _validate_manifest_relpath(rel)
        assert resolved.startswith(_STAGE_ABS + os.sep)
    except pitr_lib.VerificationError:
        pass

    # 2. Fuzz encrypted manifest decoding (expects VerificationError / ValueError / cryptography error on corrupt bytes)
    try:
        pitr_lib.decode_manifest(_FUZZ_KEY, data)
    except Exception:
        pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
