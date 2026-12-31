#!/usr/bin/env python3
"""Fuzz SQLite WAL header/frame parsing and sqlite-lane blob unpacking."""
import sys
from pathlib import Path

import atheris

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
with atheris.instrument_imports():
    import sqlite_lane


_FUZZ_KEY = sqlite_lane._derive_key("fuzz-password-1234", "fuzz-ds")


def TestOneInput(data: bytes) -> None:
    # 1. WAL header + frames parser
    hdr = sqlite_lane.parse_wal_header(data)
    if hdr is not None:
        assert hdr.page_size >= 512
        parsed_hdr, committed, frames = sqlite_lane._parse_wal_bytes(data)
        assert parsed_hdr is not None
        assert isinstance(frames, bytes)
        assert committed >= 0
        assert len(frames) == committed * (sqlite_lane.WAL_FRAME_HEADER_SIZE + hdr.page_size)

    # 2. Unpack compressed / encrypted lane blobs
    for key in (None, _FUZZ_KEY):
        try:
            out = sqlite_lane._unpack_blob(data, key, aad_context="fuzz/key")
            assert isinstance(out, bytes)
        except sqlite_lane.SqliteLaneError:
            pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
