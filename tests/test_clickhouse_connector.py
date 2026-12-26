"""Unit tests for the ClickHouse connector: checklist cases + window/drift coverage.

clickhouse-connect sits behind the ``clickhouse`` extra; ``get_client`` is
monkeypatched with an in-memory fake shaped like the driver's ``StreamContext``
(context manager exposing ``.source.column_names``), so no server is involved.
The five-case checklist from AGENTS.md (populated / empty / idempotent /
error / drift) is joined by configuration, query-composition, read-only, and
batching coverage.
"""

import re
import sys
from datetime import UTC, datetime
from typing import Any

import clickhouse_connect
import pyarrow as pa
import pytest
from clickhouse_connect.driver import exceptions

from balt.connectors.clickhouse import ClickHouseConnector, ClickHouseStream
from balt.connectors.clickhouse.connector import ClickHouseSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

DSN = "clickhouse://fake-user:fake-pass@fake-host/balt"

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

_WRITE_WORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|OPTIMIZE|GRANT)\b", re.IGNORECASE
)


def _spec() -> StreamSpec:
    return StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )


class _FakeSource:
    def __init__(self, column_names: tuple[str, ...]) -> None:
        self.column_names = column_names


class _FakeStreamContext:
    """A StreamContext-shaped one-shot row stream over in-memory rows."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        column_names: tuple[str, ...],
        *,
        fail_after: int | None = None,
        fail_error: Exception | None = None,
    ) -> None:
        self.source = _FakeSource(column_names)
        self._rows = rows
        self._column_names = column_names
        self._position = 0
        self._fail_after = fail_after
        self._fail_error = fail_error
        self._active = False
        self.closed = False

    def __enter__(self) -> "_FakeStreamContext":
        self._active = True
        return self

    def __exit__(self, *exc_info: object) -> bool:
        self._active = False
        self.closed = True
        return False

    def __iter__(self) -> "_FakeStreamContext":
        return self

    def __next__(self) -> tuple[Any, ...]:
        if not self._active:
            raise RuntimeError("stream iterated outside its context manager")
        if self._fail_after is not None and self._position >= self._fail_after:
            assert self._fail_error is not None
            raise self._fail_error
        if self._position >= len(self._rows):
            raise StopIteration
        row = self._rows[self._position]
        self._position += 1
        return tuple(row[name] for name in self._column_names)


class _FakeClient:
    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        *,
        query_error: Exception | None = None,
        fail_after: int | None = None,
        fail_error: Exception | None = None,
        connect_error: Exception | None = None,
    ) -> None:
        self.rows = ROWS if rows is None else rows
        self.query_error = query_error
        self.fail_after = fail_after
        self.fail_error = fail_error
        self.connect_error = connect_error
        self.connect_calls = 0
        self.dsn: str | None = None
        self.calls: list[dict[str, Any]] = []
        self.stream: _FakeStreamContext | None = None
        self.closed = False

    def query_rows_stream(
        self,
        query: str,
        parameters: dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_tz: str | None = None,
    ) -> _FakeStreamContext:
        self.calls.append(
            {
                "query": query,
                "parameters": parameters,
                "settings": settings,
                "query_tz": query_tz,
            }
        )
        if self.query_error is not None:
            raise self.query_error
        self.stream = _FakeStreamContext(
            self.rows,
            SCHEMA_NAMES,
            fail_after=self.fail_after,
            fail_error=self.fail_error,
        )
        return self.stream

    def close(self) -> None:
        self.closed = True


SCHEMA_NAMES = tuple(SCHEMA.names)


def _install(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]] | None = None,
    **kwargs: Any,
) -> _FakeClient:
    """Patch clickhouse_connect.get_client with a fake returning the given rows/errors."""
    client = _FakeClient(rows, **kwargs)

    def get_client(**call: Any) -> _FakeClient:
        client.connect_calls += 1
        client.dsn = call.get("dsn")
        if client.connect_error is not None:
            raise client.connect_error
        return client

    monkeypatch.setattr(clickhouse_connect, "get_client", get_client)
    return client


def _connector(
    dsn: str | None = DSN,
    *,
    relation: str = "balt_data.events",
) -> ClickHouseConnector:
    return ClickHouseConnector(
        dsn,
        streams=(ClickHouseStream(spec=_spec(), relation=relation, time_column="event_ts"),),
    )


def _rows_of(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_dsn_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_CLICKHOUSE_DSN", raising=False)


# --- configuration ----------------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CLICKHOUSE_DSN", "clickhouse://env-user:env-pass@env-host/balt")
    settings = ClickHouseSettings()  # no connector arguments involved
    assert settings.dsn == "clickhouse://env-user:env-pass@env-host/balt"
    description = ClickHouseSettings.model_fields["dsn"].description or ""
    assert "BALT_CLICKHOUSE_DSN" in description


def test_env_dsn_used_when_constructor_omits_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CLICKHOUSE_DSN", "clickhouse://env-user:env-pass@env-host/balt")
    client = _install(monkeypatch)
    list(_connector(dsn=None).extract("events", WINDOW))
    assert client.dsn == "clickhouse://env-user:env-pass@env-host/balt"


def test_constructor_dsn_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CLICKHOUSE_DSN", "clickhouse://env-user:env-pass@env-host/balt")
    client = _install(monkeypatch)
    list(_connector(dsn=DSN).extract("events", WINDOW))
    assert client.dsn == DSN


def test_missing_dsn_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    with pytest.raises(ValueError, match="BALT_CLICKHOUSE_DSN"):
        _connector(dsn=None).extract("events", WINDOW)
    assert client.connect_calls == 0  # rejected before any connection


def test_invalid_dsn_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    with pytest.raises(ValueError, match="BALT_CLICKHOUSE_DSN"):
        _connector(dsn="not-a-connection-url").extract("events", WINDOW)
    assert client.connect_calls == 0


def test_dsn_validation_precedes_driver_import(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "clickhouse_connect", None)
    with pytest.raises(ValueError, match="BALT_CLICKHOUSE_DSN"):
        _connector(dsn="mysql://wrong-scheme@host/db").extract("events", WINDOW)


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "clickhouse_connect", None)
    with pytest.raises(ImportError, match=r"balt-etl\[clickhouse\]"):
        _connector().extract("events", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


# --- query composition and window semantics ---------------------------------


def test_window_bounds_are_bound_parameters_and_half_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    call = client.calls[0]
    query = call["query"]
    assert ">= {window_start:DateTime64(6, 'UTC')}" in query
    assert "< {window_end:DateTime64(6, 'UTC')}" in query
    assert "<=" not in query
    assert "2026-01-01" not in query  # bounds never interpolated into the SQL text
    assert "ORDER BY `id`" in query  # deterministic total order for reruns
    assert call["parameters"] == {"window_start": WINDOW.start, "window_end": WINDOW.end}
    assert call["query_tz"] == "UTC"
    assert call["settings"] == {"max_block_size": 10_000}


def test_projection_reads_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    select_list, _sep, _rest = client.calls[0]["query"].partition(" FROM ")
    assert select_list == "SELECT `id`, `event_date`, `event_ts`, `payload`"
    assert "*" not in select_list


def test_only_read_only_select_statements_execute(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    for call in client.calls:
        query = call["query"]
        assert query.startswith("SELECT ")
        assert _WRITE_WORDS.search(query) is None


def test_single_part_relation_uses_dsn_database(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    list(_connector(relation="events").extract("events", WINDOW))
    assert "FROM `events`" in client.calls[0]["query"]


def test_invalid_relation_rejected_before_connecting(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch)
    with pytest.raises(ValueError, match="invalid ClickHouse relation id"):
        _connector(relation="balt-data.events").extract("events", WINDOW)
    assert client.connect_calls == 0


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch)
    window = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 2, tzinfo=UTC),
    )
    batches = list(_connector().extract("events", window))
    assert _rows_of(batches) == ROWS
    assert client.calls[0]["parameters"] == {"window_start": window.start, "window_end": window.end}


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matching spec.schema."""
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    _install(monkeypatch, rows=[])
    connector = _connector()
    assert list(connector.extract("events", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    _install(monkeypatch)
    connector = _connector()
    first = _rows_of(list(connector.extract("events", WINDOW)))
    second = _rows_of(list(connector.extract("events", WINDOW)))
    assert first == second == ROWS


def test_4_connection_failure_raises_with_zero_batches_and_chains_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 4 — a driver failure raises and preserves the underlying error."""
    _install(
        monkeypatch,
        connect_error=exceptions.OperationalError("connection refused by fake-host"),
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="connection refused") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert emitted == []
    assert isinstance(excinfo.value.__cause__, exceptions.Error)


def test_4_client_failure_mid_stream_raises_not_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec: a client failure while rows stream raises instead of returning a truncated result."""
    client = _install(
        monkeypatch,
        fail_after=1,
        fail_error=exceptions.StreamFailureError("connection reset while streaming rows"),
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(exceptions.StreamFailureError, match="connection reset while streaming"):
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert client.stream is not None and client.stream.closed
    assert client.closed


def test_5_schema_drift_missing_declared_column_raises_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills."""
    for code, name in ((16, "NO_SUCH_COLUMN_IN_TABLE"), (47, "UNKNOWN_IDENTIFIER"), (60, "UNKNOWN_TABLE")):
        client = _install(
            monkeypatch,
            query_error=exceptions.DatabaseError(
                f"Code: {code}. DB::Exception: Unknown identifier 'payload'",
                code=code,
                name=name,
            ),
        )
        emitted: list[pa.RecordBatch] = []
        with pytest.raises(ValueError) as excinfo:
            emitted.extend(_connector().extract("events", WINDOW))
        message = str(excinfo.value)
        assert "'events'" in message
        assert "balt_data.events" in message
        assert "payload" in message
        assert emitted == []
        assert client.closed  # the stream context and client closed on the priming error


def test_5_source_gained_column_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec: a source column added after the spec was declared leaves the stream unchanged."""
    _install(monkeypatch, rows=[{**ROWS[0], "newly_added_col": "ignored"}])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_other_driver_errors_are_reraised_untranslated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch, query_error=exceptions.DataError("malformed native block"))
    with pytest.raises(exceptions.DataError, match="malformed native block"):
        list(_connector().extract("events", WINDOW))


# --- batching ---------------------------------------------------------------


def test_batching_at_two_rows_flushes_multiple_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr("balt.connectors.clickhouse.connector._BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per batch
    assert [batch.num_rows for batch in batches] == [2, 2, 2]
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)
    assert client.stream is not None and client.stream.closed
    assert client.closed  # normal completion closes the stream context and client
