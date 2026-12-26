"""Unit tests for the Redshift connector: checklist cases + drift scenarios.

psycopg is the driver behind the ``redshift`` extra too (Redshift speaks
the PostgreSQL wire protocol); `connect` is monkeypatched so no server is
involved. The four-case checklist (populated / empty / idempotent / error)
is joined by the fifth schema-drift case from AGENTS.md.
"""

import sys
from datetime import datetime, timezone
from typing import Any

import psycopg
import pyarrow as pa
import pytest

from balt.connectors.redshift import RedshiftConnector, RedshiftStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.string()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

ROWS: list[dict[str, Any]] = [
    {
        "id": 1,
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "payload": "a",
    },
    {
        "id": 2,
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
        "payload": "b",
    },
]


@pytest.fixture(autouse=True)
def _no_dsn_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_REDSHIFT_DSN", raising=False)


class _FakeCursor:
    def __init__(
        self,
        rows: list[dict[str, Any]],
        execute_error: Exception | None,
        log: list[tuple[str, tuple[Any, ...]]],
    ) -> None:
        self._rows = list(rows)
        self._execute_error = execute_error
        self._log = log
        self.fetch_calls = 0
        self.closed = False

    def execute(self, query: Any, params: tuple[Any, ...] | None = None) -> None:
        self._log.append((query.as_string(None), params or ()))
        if self._execute_error is not None:
            raise self._execute_error

    def fetchmany(self, size: int) -> list[dict[str, Any]]:
        self.fetch_calls += 1
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, rows: list[dict[str, Any]], execute_error: Exception | None) -> None:
        self._rows = rows
        self._execute_error = execute_error
        self.log: list[tuple[str, tuple[Any, ...]]] = []
        self.cursors: list[_FakeCursor] = []
        self.dsn: str | None = None
        self.closed = False
        self.row_factory: Any = None

    def cursor(self, name: str | None = None) -> _FakeCursor:
        cursor = _FakeCursor(self._rows, self._execute_error, self.log)
        self.cursors.append(cursor)
        return cursor

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]] | None = None,
    *,
    connect_error: Exception | None = None,
    execute_error: Exception | None = None,
) -> _FakeConnection:
    """Patch psycopg.connect with a fake returning the given rows/errors."""
    connection = _FakeConnection(ROWS if rows is None else rows, execute_error)

    def connect(dsn: str) -> _FakeConnection:
        if connect_error is not None:
            raise connect_error
        connection.dsn = dsn
        return connection

    monkeypatch.setattr(psycopg, "connect", connect)
    return connection


def _connector(dsn: str | None = "redshift://fake-host/balt") -> RedshiftConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return RedshiftConnector(
        dsn,
        streams=(RedshiftStream(spec=spec, relation="balt_data.events", time_column="event_ts"),),
    )


# --- configuration ----------------------------------------------------------


def test_env_dsn_used_when_constructor_omits_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_REDSHIFT_DSN", "redshift://env-host/balt")
    connection = _install(monkeypatch)
    list(_connector(dsn=None).extract("events", WINDOW))
    assert connection.dsn == "redshift://env-host/balt"


def test_constructor_dsn_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_REDSHIFT_DSN", "redshift://env-host/balt")
    connection = _install(monkeypatch)
    list(_connector(dsn="redshift://ctor-host/balt").extract("events", WINDOW))
    assert connection.dsn == "redshift://ctor-host/balt"


def test_missing_dsn_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_REDSHIFT_DSN"):
        _connector(dsn=None).extract("events", WINDOW)


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream"):
        _connector().extract("nope", WINDOW)


# --- window semantics -------------------------------------------------------


def test_window_bounds_are_parameterized_and_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    query, params = connection.log[0]
    assert ">= %s" in query
    assert "< %s" in query
    assert "<= %s" not in query
    # bounds come from the window argument, nothing else
    assert params == (WINDOW.start, WINDOW.end)


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    connector = _connector()

    def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
        return [row for batch in batches for row in batch.to_pylist()]

    first = rows_of(*connector.extract("events", WINDOW))
    second = rows_of(*connector.extract("events", WINDOW))
    assert first == second == ROWS


# --- batching ---------------------------------------------------------------


def test_multi_round_fetching_keeps_schema_and_closes_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr("balt.connectors.redshift.connector._BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per fetchmany round
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)
    cursor = connection.cursors[0]
    assert cursor.fetch_calls == 4  # 3 full rounds + the terminating empty one
    assert cursor.closed
    assert connection.closed


# --- failure translation -----------------------------------------------------


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(ImportError, match=r"balt-etl\[redshift\]"):
        _connector().extract("events", WINDOW)


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, connect_error=psycopg.OperationalError("connection refused: rs:5439"))
    with pytest.raises(ConnectionError, match="connection refused") as excinfo:
        _connector().extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, psycopg.OperationalError)


def test_missing_declared_column_identifies_stream_column_and_relation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(
        monkeypatch,
        execute_error=psycopg.errors.UndefinedColumn('column "event_ts" does not exist'),
    )
    with pytest.raises(ValueError) as excinfo:
        _connector().extract("events", WINDOW)
    message = str(excinfo.value)
    assert "'events'" in message
    assert "event_ts" in message
    assert "balt_data.events" in message
    assert connection.closed
    assert connection.cursors[0].fetch_calls == 0  # raised before any row was fetched


# --- schema drift ------------------------------------------------------------


def test_source_gained_column_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[{**ROWS[0], "newly_added_col": "ignored"}])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_projection_reads_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    select_list, _sep, _rest = connection.log[0][0].partition(" FROM ")
    assert select_list == 'SELECT "id", "event_date", "event_ts", "payload"'
    assert "*" not in select_list


def test_dropped_column_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(
        monkeypatch,
        execute_error=psycopg.errors.UndefinedColumn('column "payload" does not exist'),
    )
    with pytest.raises(ValueError, match="payload"):
        _connector().extract("events", WINDOW)
    assert connection.cursors[0].fetch_calls == 0  # never NULL-filled, never emptied


def test_renamed_column_raises_naming_the_old_name(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(
        monkeypatch,
        execute_error=psycopg.errors.UndefinedColumn('column "event_ts" does not exist'),
    )
    with pytest.raises(ValueError, match="event_ts"):
        _connector().extract("events", WINDOW)
    assert connection.cursors[0].fetch_calls == 0


def test_incompatible_retyped_values_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch, rows=[{**ROWS[0], "id": "not-an-int"}])
    with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError, ValueError, TypeError)):
        list(_connector().extract("events", WINDOW))
    assert connection.closed  # generator cleanup ran on the failure path


def test_compatible_values_emit_declared_types(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    batch = next(iter(_connector().extract("events", WINDOW)))
    assert batch.schema.equals(SCHEMA, check_metadata=False)
    assert batch.schema.field("event_ts").type.tz == "UTC"
