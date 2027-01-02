"""Sentinel test for the no-secrets logging rule (add-stdlib-logging 5.1).

A writer load and a connector extract both authenticate with a known password
while every ``balt`` logger runs at DEBUG into a capturing handler; no
formatted record may contain the sentinel or any credential-bearing URI.
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.writers.postgres import write_postgres

SENTINEL = "s3ntinel-passw0rd-DO-NOT-LOG"
DSN = f"postgresql://balt_user:{SENTINEL}@db-host.internal:5432/balt"

#: A URI with userinfo (``scheme://user:pass@host``) — never allowed in a record.
CREDENTIAL_URI = re.compile(r"\w+://[^/\s@]+@")

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


@pytest.fixture(autouse=True)
def _no_dsn_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_POSTGRES_DSN", raising=False)


class _FakeCursor:
    def __init__(self) -> None:
        self._rows: list[dict[str, Any]] = []
        self.closed = False

    def execute(self, query: Any, params: tuple[Any, ...] | None = None) -> None:
        return None

    def fetchmany(self, size: int) -> list[dict[str, Any]]:
        rows, self._rows = self._rows[:size], self._rows[size:]
        return rows

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self) -> None:
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.dsn: str | None = None
        self.closed = False
        self.autocommit = False
        self.row_factory: Any = None

    def cursor(self, name: str | None = None) -> _FakeCursor:
        return _FakeCursor()

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


def _install(monkeypatch: pytest.MonkeyPatch) -> _FakeConnection:
    connection = _FakeConnection()

    def connect(dsn: str) -> _FakeConnection:
        connection.dsn = dsn
        return connection

    monkeypatch.setattr("psycopg.connect", connect)
    return connection


def _assert_no_secrets(caplog: pytest.LogCaptureFixture, expected_prefix: str) -> None:
    messages = [record.getMessage() for record in caplog.records]
    assert any(record.name.startswith(expected_prefix) for record in caplog.records), (
        f"expected at least one {expected_prefix}* record, got "
        f"{[record.name for record in caplog.records]}"
    )
    assert messages, "capture was empty — the sentinel check would be vacuous"
    for message in messages:
        assert SENTINEL not in message, message
        assert not CREDENTIAL_URI.search(message), message


def test_writer_load_at_debug_never_logs_the_password(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        write_mode="overwrite_partition",
        partition_by=("event_date",),
        primary_key=("id",),
    )
    batch = pa.RecordBatch.from_pydict(
        {
            "id": [1],
            "event_date": [date(2026, 1, 1)],
            "event_ts": [datetime(2026, 1, 1, 10, 30, tzinfo=UTC)],
            "payload": ["a"],
        },
        schema=SCHEMA,
    )

    with caplog.at_level(logging.DEBUG, logger="balt"):
        write_postgres(spec, iter([batch]), dsn=DSN, table="balt_data.events")

    _assert_no_secrets(caplog, "balt.writers")


def test_connector_extract_at_debug_never_logs_the_password(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install(monkeypatch)
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    connector = PostgresConnector(
        DSN,
        streams=(PostgresStream(spec=spec, relation="balt_data.events", time_column="event_ts"),),
    )

    with caplog.at_level(logging.DEBUG, logger="balt"):
        list(connector.extract("events", WINDOW))

    _assert_no_secrets(caplog, "balt.connectors")
