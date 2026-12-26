"""Unit tests for the MySQL connector: checklist cases + drift scenarios.

PyMySQL is the driver behind the ``mysql`` extra; ``connect`` is monkeypatched
so no server is involved. The five-case checklist from AGENTS.md (populated /
empty / idempotent / error / drift) is joined by configuration, window, and
batching coverage.
"""

import sys
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pymysql
import pytest

from balt.connectors.mysql import MySQLConnector, MySQLStream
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
    monkeypatch.delenv("BALT_MYSQL_DSN", raising=False)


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

    def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
        self._log.append((query, params or ()))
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
        self.kwargs: dict[str, Any] = {}
        self.closed = False

    def cursor(self) -> _FakeCursor:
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
    """Patch pymysql.connect with a fake returning the given rows/errors."""
    connection = _FakeConnection(ROWS if rows is None else rows, execute_error)

    def connect(**kwargs: Any) -> _FakeConnection:
        if connect_error is not None:
            raise connect_error
        connection.kwargs = kwargs
        return connection

    monkeypatch.setattr(pymysql, "connect", connect)
    return connection


def _connector(
    dsn: str | None = "mysql://fake-user:fake-pass@fake-host/balt",
    *,
    relation: str = "balt_data.events",
) -> MySQLConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return MySQLConnector(
        dsn,
        streams=(MySQLStream(spec=spec, relation=relation, time_column="event_ts"),),
    )


# --- configuration ----------------------------------------------------------


def test_env_dsn_used_when_constructor_omits_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MYSQL_DSN", "mysql://env-user:env-pass@env-host/balt")
    connection = _install(monkeypatch)
    list(_connector(dsn=None).extract("events", WINDOW))
    assert connection.kwargs["host"] == "env-host"
    assert connection.kwargs["user"] == "env-user"
    assert connection.kwargs["password"] == "env-pass"
    assert connection.kwargs["database"] == "balt"


def test_constructor_dsn_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MYSQL_DSN", "mysql://env-user:env-pass@env-host/balt")
    connection = _install(monkeypatch)
    list(_connector(dsn="mysql://ctor-user:ctor-pass@ctor-host/balt").extract("events", WINDOW))
    assert connection.kwargs["host"] == "ctor-host"
    assert connection.kwargs["user"] == "ctor-user"


def test_missing_dsn_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_MYSQL_DSN"):
        _connector(dsn=None).extract("events", WINDOW)


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream"):
        _connector().extract("nope", WINDOW)


def test_dsn_components_are_decoded_and_port_defaults_to_3306(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(monkeypatch)
    list(_connector(dsn="mysql://us%40er:p%40ss@db-host/analytics").extract("events", WINDOW))
    assert connection.kwargs["host"] == "db-host"
    assert connection.kwargs["port"] == 3306
    assert connection.kwargs["user"] == "us@er"
    assert connection.kwargs["password"] == "p@ss"
    assert connection.kwargs["database"] == "analytics"
    assert connection.kwargs["cursorclass"] is pymysql.cursors.DictCursor


def test_ssl_query_param_maps_to_default_ssl_context(monkeypatch: pytest.MonkeyPatch) -> None:
    import ssl as ssl_module

    connection = _install(monkeypatch)
    list(_connector(dsn="mysql://u:p@host/balt?ssl=true").extract("events", WINDOW))
    assert isinstance(connection.kwargs["ssl"], ssl_module.SSLContext)


def test_ssl_absent_unless_requested(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert "ssl" not in connection.kwargs


def test_invalid_relation_id_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    with pytest.raises(ValueError, match="invalid MySQL table id"):
        _connector(relation="balt-data.events").extract("events", WINDOW)
    assert connection.kwargs == {}  # rejected before connecting


# --- window semantics -------------------------------------------------------


def test_window_bounds_are_parameterized_and_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    query, params = connection.log[0]
    assert ">= %s" in query
    assert "< %s" in query
    assert "<= %s" not in query
    assert "ORDER BY `id`" in query  # deterministic total order for reruns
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
    monkeypatch.setattr("balt.connectors.mysql.connector._BATCH_ROWS", 2)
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
    monkeypatch.setitem(sys.modules, "pymysql", None)
    with pytest.raises(ImportError, match=r"balt-etl\[mysql\]"):
        _connector().extract("events", WINDOW)


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        connect_error=pymysql.err.OperationalError(
            2003, "Can't connect to MySQL server on 'db-host:3306'"
        ),
    )
    with pytest.raises(ConnectionError, match="Can't connect to MySQL") as excinfo:
        _connector().extract("events", WINDOW)
    assert isinstance(excinfo.value.__cause__, pymysql.MySQLError)


def test_missing_declared_column_identifies_stream_column_and_relation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(
        monkeypatch,
        execute_error=pymysql.err.OperationalError(
            1054, "Unknown column 'event_ts' in 'field list'"
        ),
    )
    with pytest.raises(ValueError) as excinfo:
        _connector().extract("events", WINDOW)
    message = str(excinfo.value)
    assert "'events'" in message
    assert "event_ts" in message
    assert "balt_data.events" in message
    assert connection.closed
    assert connection.cursors[0].fetch_calls == 0  # raised before any row was fetched


def test_missing_relation_identifies_stream_and_relation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _install(
        monkeypatch,
        execute_error=pymysql.err.ProgrammingError(1146, "Table 'balt_data.events' doesn't exist"),
    )
    with pytest.raises(ValueError, match="balt_data.events") as excinfo:
        _connector().extract("events", WINDOW)
    assert "'events'" in str(excinfo.value)
    assert connection.closed
    assert connection.cursors[0].fetch_calls == 0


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
    assert select_list == "SELECT `id`, `event_date`, `event_ts`, `payload`"
    assert "*" not in select_list


def test_dropped_column_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(
        monkeypatch,
        execute_error=pymysql.err.OperationalError(
            1054, "Unknown column 'payload' in 'field list'"
        ),
    )
    with pytest.raises(ValueError, match="payload"):
        _connector().extract("events", WINDOW)
    assert connection.cursors[0].fetch_calls == 0  # never NULL-filled, never emptied


def test_renamed_column_raises_naming_the_old_name(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _install(
        monkeypatch,
        execute_error=pymysql.err.OperationalError(
            1054, "Unknown column 'event_ts' in 'field list'"
        ),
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
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert batches[0].schema.field("event_ts").type.tz == "UTC"
