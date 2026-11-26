"""The identifier capture reads WRDS through the current connection API."""

from __future__ import annotations

import os
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("psycopg")

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sql" / "xpressfeed_views"))

import capture_sec_ids  # noqa: E402

pytestmark = pytest.mark.unit


class FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, args=None):
        pass

    def fetchall(self):
        return [("001000", "01", "CUSIP", "12345678", date(2020, 1, 1), None)]


class FakeConnection:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return FakeCursor()


def test_wrds_password_goes_through_the_environment_not_the_conninfo(monkeypatch):
    seen = {}

    def connect(conninfo, **kwargs):
        seen["conninfo"] = conninfo
        seen["pgpassword"] = os.environ.get("PGPASSWORD")
        return FakeConnection()

    monkeypatch.delenv("PGPASSWORD", raising=False)
    monkeypatch.setattr(capture_sec_ids.psycopg, "connect", connect)

    history = capture_sec_ids.read_authoritative_history(
        {"ENV_USERNAME": "someone", "ENV_PASSWORD": "s3cret"}
    )

    assert history.height == 1
    assert "user='someone'" in seen["conninfo"]
    assert "s3cret" not in seen["conninfo"]
    assert seen["pgpassword"] == "s3cret"
    assert "PGPASSWORD" not in os.environ
