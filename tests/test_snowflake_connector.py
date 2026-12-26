"""Unit tests for the Snowflake connector: checklist cases + drift scenarios.

The connector SDK (snowflake-connector-python) is an optional extra and is
not needed here: the connector's ``connect`` seam injects a fake
connection/cursor so no account credentials or network access are involved.
The five-case checklist (populated / empty / idempotent / error / drift) is
joined by settings resolution, window parameterization, identifier
validation, deterministic ordering, and batch round-fetching tests.
"""

import sys
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.snowflake import SnowflakeConnector, SnowflakeStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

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

# positional tuples of exactly the declared columns, as the cursor returns them
ROWS: list[tuple[Any, ...]] = [
    (1, "2026-01-01", datetime(2026, 1, 1, 10, 30, tzinfo=UTC), "a"),
    (2, "2026-01-01", datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "b"),
]


@pytest.fixture(autouse=True)
def _no_snowflake_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("ACCOUNT", "USER", "PASSWORD", "DATABASE", "SCHEMA", "WAREHOUSE", "ROLE"):
        monkeypatch.delenv(f"BALT_SNOWFLAKE_{variable}", raising=False)


class _FakeCursor:
    """Replays positional rows in fetchmany rounds; optional execute failure."""

    def __init__(
        self,
        rows: list[tuple[Any, ...]],
        execute_error: Exception | None,
        log: dict[str, Any],
    ) -> None:
        self._rows = list(rows)
        self._execute_error = execute_error
        self._log = log

    def execute(self, query: str, params: object = None) -> None:
        self._log["query"] = query
        self._log["params"] = params
        if self._execute_error is not None:
            raise self._execute_error

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        chunk, self._rows = self._rows[:size], self._rows[size:]
        self._log["fetches"] = self._log.get("fetches", 0) + 1
        return chunk

    def close(self) -> None:
        self._log["cursor_closed"] = True


class _FakeConnection:
    def __init__(
        self,
        rows: list[tuple[Any, ...]],
        execute_error: Exception | None,
        log: dict[str, Any],
    ) -> None:
        self._rows = rows
        self._execute_error = execute_error
        self._log = log

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._rows, self._execute_error, self._log)

    def close(self) -> None:
        self._log["closed"] = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[tuple[Any, ...]] | None = None,
    *,
    execute_error: Exception | None = None,
    connect_error: Exception | None = None,
) -> dict[str, Any]:
    """Install a fake ``connect`` seam; the returned log records the interaction."""
    log: dict[str, Any] = {}
    fake_rows = ROWS if rows is None else rows

    def connect(**kwargs: Any) -> _FakeConnection:
        log["connect_kwargs"] = kwargs
        if connect_error is not None:
            raise connect_error
        return _FakeConnection(fake_rows, execute_error, log)

    log["connect"] = connect
    return log


def _connector(
    log: dict[str, Any], table: str = "balt_data.events", **overrides: Any
) -> SnowflakeConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return SnowflakeConnector(
        streams=(SnowflakeStream(spec=spec, table=table, time_column="event_ts"),),
        connect=log["connect"],
        **overrides,
    )


# --- configuration ----------------------------------------------------------


def test_env_settings_flow_to_connect_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SNOWFLAKE_ACCOUNT", "env-account")
    monkeypatch.setenv("BALT_SNOWFLAKE_USER", "etl_user")
    monkeypatch.setenv("BALT_SNOWFLAKE_PASSWORD", "env-password")
    monkeypatch.setenv("BALT_SNOWFLAKE_DATABASE", "analytics")
    monkeypatch.setenv("BALT_SNOWFLAKE_SCHEMA", "public")
    monkeypatch.setenv("BALT_SNOWFLAKE_WAREHOUSE", "etl_wh")
    monkeypatch.setenv("BALT_SNOWFLAKE_ROLE", "etl_role")
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    assert log["connect_kwargs"] == {
        "account": "env-account",
        "user": "etl_user",
        "password": "env-password",
        "database": "analytics",
        "schema": "public",
        "warehouse": "etl_wh",
        "role": "etl_role",
    }


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SNOWFLAKE_ACCOUNT", "env-account")
    log = _install(monkeypatch)
    list(_connector(log, account="ctor-account").extract("events", WINDOW))
    assert log["connect_kwargs"]["account"] == "ctor-account"


def test_constructor_settings_flow_when_environment_is_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(monkeypatch)
    list(
        _connector(
            log, account="ctor-account", warehouse="ctor_wh", role="ctor_role"
        ).extract("events", WINDOW)
    )
    assert log["connect_kwargs"] == {
        "account": "ctor-account",
        "warehouse": "ctor_wh",
        "role": "ctor_role",
    }


def test_unknown_stream_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    with pytest.raises(KeyError, match="unknown stream"):
        _connector(log).extract("nope", WINDOW)


# --- window semantics -------------------------------------------------------


def test_window_bounds_are_parameterized_and_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    query = log["query"]
    assert '>= %s' in query
    assert '< %s' in query
    assert '<= %s' not in query
    assert log["params"] == (WINDOW.start, WINDOW.end)
    assert all(value.tzinfo is not None for value in log["params"])


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    counts = assert_connector_contract(_connector(log), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=[])
    counts = assert_connector_contract(_connector(log), WINDOW)
    assert counts == {"events": 0}


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    connector = _connector(log)

    def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
        return [row for batch in batches for row in batch.to_pylist()]

    first = rows_of(*connector.extract("events", WINDOW))
    second = rows_of(*connector.extract("events", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == [1, 2]


def test_order_by_makes_emission_deterministic(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    assert 'ORDER BY "id"' in log["query"]  # primary key wins the tie-break


# --- batching ---------------------------------------------------------------


def test_multi_round_fetching_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr("balt.connectors.snowflake.connector._BATCH_ROWS", 2)
    batches = list(_connector(log).extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per fetched round
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)


# --- failure translation -----------------------------------------------------


def test_missing_sdk_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "snowflake", None)
    spec = StreamSpec(name="events", schema=SCHEMA)
    connector = SnowflakeConnector(
        streams=(SnowflakeStream(spec=spec, table="balt_data.events", time_column="event_ts"),),
    )
    with pytest.raises(ImportError, match=r"balt-etl\[snowflake\]"):
        list(connector.extract("events", WINDOW))


def test_connection_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, connect_error=RuntimeError("authentication failed"))
    with pytest.raises(ConnectionError, match="snowflake connection failed") as excinfo:
        list(_connector(log).extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert "authentication failed" in str(excinfo.value)


def test_query_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, execute_error=RuntimeError("access denied"))
    with pytest.raises(ConnectionError, match="snowflake query failed: access denied") as excinfo:
        list(_connector(log).extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, RuntimeError)


def test_missing_table_identifies_stream_and_table(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(
        monkeypatch,
        execute_error=RuntimeError(
            "002003 (02000): SQL compilation error: Object 'BALT_DATA.EVENTS' does not exist"
        ),
    )
    with pytest.raises(ValueError) as excinfo:
        list(_connector(log).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "balt_data.events" in message
    assert isinstance(excinfo.value.__cause__, RuntimeError)


def test_invalid_table_id_rejected_before_connecting(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    with pytest.raises(ValueError, match="invalid Snowflake table id"):
        list(_connector(log, table="balt;DROP TABLE x").extract("events", WINDOW))
    assert "connect_kwargs" not in log  # rejected before any connection was opened


# --- schema drift ------------------------------------------------------------


def test_source_gained_column_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=[(*row, "ignored") for row in ROWS])
    batches = list(_connector(log).extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_projection_reads_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    select_list, _sep, _rest = log["query"].partition(" FROM ")
    assert select_list == 'SELECT "id", "event_date", "event_ts", "payload"'
    assert "*" not in select_list


def test_dropped_column_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    # the server rejects the query when a declared column is gone, so the
    # translation must fire before any batch is emitted (never NULL-filled)
    log = _install(
        monkeypatch,
        execute_error=RuntimeError(
            "000904 (42000): SQL compilation error: invalid identifier 'PAYLOAD'"
        ),
    )
    collected: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector(log).extract("events", WINDOW):
            collected.append(batch)
    assert collected == []  # never NULL-filled, never emptied
    message = str(excinfo.value).lower()
    assert "'events'" in message
    assert "balt_data.events" in message
    assert "payload" in message
