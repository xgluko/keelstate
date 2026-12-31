#!/usr/bin/env python3
"""Fuzz the owner.json reader using an in-memory storage response."""
import json
import sys
from pathlib import Path

import atheris

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
with atheris.instrument_imports():
    import s3_epoch


class MemoryClient:
    body = b""

    def request(self, method, key, **kwargs):
        return 200, '"fuzz-etag"', self.body


client = MemoryClient()
store = s3_epoch.EpochStore(client)


def TestOneInput(data: bytes) -> None:
    client.body = data
    try:
        expected = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeError):
        try:
            store.get_owner("fuzz")
        except s3_epoch.S3RemoteTimeoutError:
            return
        raise AssertionError("Invalid owner.json was accepted")
    except RecursionError:
        return

    if not isinstance(expected, dict):
        try:
            store.get_owner("fuzz")
        except s3_epoch.S3RemoteTimeoutError:
            return
        raise AssertionError(f"Non-object owner.json ({type(expected).__name__}) was accepted")

    record, etag = store.get_owner("fuzz")
    assert etag == "fuzz-etag"
    assert isinstance(record, dict)


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
