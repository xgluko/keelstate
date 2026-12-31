#!/usr/bin/env python3
"""Fuzz S3 URL parsing, dataset key validation, and ListObjectsV2 XML parsing."""
import sys
from pathlib import Path

import atheris

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
with atheris.instrument_imports():
    import s3_epoch


class XMLClient(s3_epoch.S3Client):
    def __init__(self):
        super().__init__("http://127.0.0.1:9", "bucket", "ak", "sk")
        self._body = b""

    def request(self, method, key="", **kwargs):
        return 200, '"etag"', self._body


xml_client = XMLClient()
store = s3_epoch.EpochStore(xml_client, "grail/v1")


def TestOneInput(data: bytes) -> None:
    text = data.decode("utf-8", errors="ignore")

    # 1. Fuzz parse_s3_url
    try:
        bucket, prefix = s3_epoch.parse_s3_url(text)
        assert bucket and "/" not in bucket
        assert not prefix.startswith("/") and not prefix.endswith("/")
    except s3_epoch.S3ConfigError:
        pass

    # 2. Fuzz owner_key dataset validation
    try:
        key = store.owner_key(text)
        assert "/../" not in key and "\\" not in key
    except s3_epoch.S3ConfigError:
        pass

    # 3. Fuzz ListObjectsV2 XML parser (single-page or bounded pagination)
    xml_client._body = data
    try:
        keys = xml_client.list_keys("pref/", max_keys=50)
        assert isinstance(keys, list)
        assert len(keys) <= 50
    except s3_epoch.S3RemoteTimeoutError:
        pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
