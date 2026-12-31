"""Pytest teardown for Keelstate experiments."""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc


@pytest.fixture(autouse=True)
def _keelstate_process_teardown():
    with _proc.scope():
        yield


def pytest_sessionfinish(session, exitstatus):
    if _proc._installed:
        _proc.cleanup()
