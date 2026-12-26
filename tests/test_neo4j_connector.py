"""Unit tests for the Neo4j connector: checklist cases + drift scenarios.

The official driver is faked at ``GraphDatabase.driver`` (no server is
involved). Each extract runs two queries in one session — validation first,
then the main projection — so the fake session replays scripted results in
call order. The five-case checklist from AGENTS.md (populated / empty /
idempotent / error / schema drift) is joined by configuration precedence,
window-parameter, ordering, batching, and temporal-normalization cases.
"""

import sys
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

import neo4j
import pyarrow as pa
import pytest
from neo4j.exceptions import Neo4jError
from neo4j.time import DateTime

from balt.connectors.neo4j import Neo4jConnector, Neo4jStream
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

VALIDATION_OK: dict[str, Any] = {"bad": 0, "missing": []}

_ENV_VARS = ("BALT_NEO4J_URI", "BALT_NEO4J_USER", "BALT_NEO4J_PASSWORD")


@pytest.fixture(autouse=True)
def _no_neo4j_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_NEO4J_* variables must not leak into configuration tests."""
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


class _FakeRecord:
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def data(self) -> dict[str, Any]:
        return dict(self._data)


class _FakeResult:
    def __init__(self, records: list[_FakeRecord]) -> None:
        self._records = records

    def single(self) -> _FakeRecord | None:
        return self._records[0] if self._records else None

    def __iter__(self) -> Iterator[_FakeRecord]:
        return iter(self._records)


class _FakeSession:
    """Replays one scripted result per query the connector issues, in order."""

    def __init__(self, script: list[Any]) -> None:
        self._script = list(script)
        self.queries: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    def run(self, query: str, parameters: dict[str, Any] | None = None) -> _FakeResult:
        self.queries.append((query, parameters or {}))
        if not self._script:
            raise AssertionError(f"unexpected query: {query}")
        step = self._script.pop(0)
        if isinstance(step, Exception):
            raise step
        return _FakeResult([_FakeRecord(row) for row in step])

    def __enter__(self) -> "_FakeSession":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.closed = True


class _FakeDriver:
    """Hands out a fresh scripted session per extract and records the connection."""

    def __init__(self, script: list[Any]) -> None:
        self._script = script
        self.sessions: list[_FakeSession] = []
        self.uri: str | None = None
        self.auth: tuple[str, str] | None = None
        self.closed = False

    def session(self) -> _FakeSession:
        session = _FakeSession(self._script)
        self.sessions.append(session)
        return session

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> "_FakeDriver":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]] | None = None,
    *,
    script: list[Any] | None = None,
    driver_error: Exception | None = None,
) -> _FakeDriver:
    """Patch neo4j.GraphDatabase.driver with a fake; return the fake driver.

    The default script is the passing validation result followed by one
    main-query record per row. ``script`` replaces it wholesale; an Exception
    entry is raised by ``run`` instead of returned.
    """
    if script is None:
        script = [[VALIDATION_OK], ROWS if rows is None else rows]
    driver = _FakeDriver(script)

    def graph_database_driver(uri: str, auth: tuple[str, str] | None = None) -> _FakeDriver:
        if driver_error is not None:
            raise driver_error
        driver.uri = uri
        driver.auth = auth
        return driver

    monkeypatch.setattr(neo4j.GraphDatabase, "driver", graph_database_driver)
    return driver


def _connector(
    uri: str | None = "bolt://fake-host:7687",
    auth: tuple[str, str] | None = ("neo4j", "secret"),
) -> Neo4jConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return Neo4jConnector(
        uri,
        auth,
        streams=(Neo4jStream(spec=spec, label="Event", time_property="event_ts"),),
    )


def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration ----------------------------------------------------------


def test_env_uri_and_auth_used_when_constructor_omits_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_NEO4J_URI", "bolt://env-host:7687")
    monkeypatch.setenv("BALT_NEO4J_USER", "env-user")
    monkeypatch.setenv("BALT_NEO4J_PASSWORD", "env-pass")
    driver = _install(monkeypatch)
    list(_connector(uri=None, auth=None).extract("events", WINDOW))
    assert driver.uri == "bolt://env-host:7687"
    assert driver.auth == ("env-user", "env-pass")


def test_constructor_uri_and_auth_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NEO4J_URI", "bolt://env-host:7687")
    monkeypatch.setenv("BALT_NEO4J_USER", "env-user")
    monkeypatch.setenv("BALT_NEO4J_PASSWORD", "env-pass")
    driver = _install(monkeypatch)
    connector = _connector(uri="bolt://ctor-host:7687", auth=("ctor", "ctor-pass"))
    list(connector.extract("events", WINDOW))
    assert driver.uri == "bolt://ctor-host:7687"
    assert driver.auth == ("ctor", "ctor-pass")


def test_default_uri_when_neither_constructor_nor_env_sets_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _install(monkeypatch)
    list(_connector(uri=None).extract("events", WINDOW))
    assert driver.uri == "bolt://localhost:7687"


def test_missing_user_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_NEO4J_USER"):
        _connector(uri=None, auth=None).extract("events", WINDOW)


def test_missing_password_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_NEO4J_USER", "env-user")
    with pytest.raises(ValueError, match="BALT_NEO4J_PASSWORD"):
        _connector(uri=None, auth=None).extract("events", WINDOW)


def test_missing_credentials_name_both_environment_variables() -> None:
    with pytest.raises(ValueError) as excinfo:
        _connector(uri=None, auth=None).extract("events", WINDOW)
    message = str(excinfo.value)
    assert "BALT_NEO4J_USER" in message
    assert "BALT_NEO4J_PASSWORD" in message


def test_unknown_stream_rejected() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "events" in str(excinfo.value)  # names the configured streams


# --- window semantics -------------------------------------------------------


def test_window_bounds_are_parameterized_and_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    driver = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    queries = driver.sessions[0].queries
    assert len(queries) == 2  # validation first, then the main projection
    for query, params in queries:
        # bounds come from the window argument, nothing else
        assert params["balt_start"] == WINDOW.start
        assert params["balt_end"] == WINDOW.end
        # half-open [start, end), the Cypher equivalent of the SQL predicate
        assert "n.`event_ts` >= $balt_start" in query
        assert "n.`event_ts` < $balt_end" in query
        assert "<= $balt_end" not in query
        assert "(n:`Event`)" in query
    assert queries[0][1]["balt_columns"] == list(SCHEMA.names)


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[])
    assert list(_connector().extract("events", WINDOW)) == []  # zero batches
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    connector = _connector()

    first = rows_of(*connector.extract("events", WINDOW))
    second = rows_of(*connector.extract("events", WINDOW))
    assert first == second == ROWS


# --- batching ---------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema_and_closes_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr("balt.connectors.neo4j.connector._BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per batch
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)
    assert driver.sessions[0].closed
    assert driver.closed


# --- failure translation -----------------------------------------------------


def test_missing_driver_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "neo4j", None)
    with pytest.raises(ImportError, match=r"balt-etl\[neo4j\]"):
        _connector().extract("events", WINDOW)


def test_driver_creation_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, driver_error=Neo4jError("no route to server"))
    with pytest.raises(ConnectionError, match="neo4j connection failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, Neo4jError)


def test_validation_query_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    driver = _install(monkeypatch, script=[Neo4jError("connection lost mid-query")])
    with pytest.raises(ConnectionError, match="neo4j query failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, Neo4jError)
    assert driver.sessions[0].closed  # validation-failure path closes resources
    assert driver.closed


def test_main_query_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    driver = _install(monkeypatch, script=[[VALIDATION_OK], Neo4jError("server died")])
    with pytest.raises(ConnectionError, match="neo4j query failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, Neo4jError)
    assert driver.sessions[0].closed
    assert driver.closed


# --- schema drift ------------------------------------------------------------


def test_source_gained_property_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[{**ROWS[0], "newly_added_col": "ignored"}])
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_projection_returns_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    driver = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    main_query = driver.sessions[0].queries[1][0]
    projection = main_query.partition("RETURN ")[2].partition(" ORDER BY ")[0]
    assert projection == (
        "n.`id` AS `id`, n.`event_date` AS `event_date`, "
        "n.`event_ts` AS `event_ts`, n.`payload` AS `payload`"
    )
    assert "*" not in projection


def test_order_by_uses_primary_key(monkeypatch: pytest.MonkeyPatch) -> None:
    driver = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    assert "ORDER BY `id`" in driver.sessions[0].queries[1][0]


def test_order_by_falls_back_to_time_property_then_first_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _install(monkeypatch)
    spec = StreamSpec(name="events", schema=SCHEMA)
    connector = Neo4jConnector(
        "bolt://fake-host:7687",
        ("neo4j", "secret"),
        streams=(Neo4jStream(spec=spec, label="Event", time_property="event_ts"),),
    )
    list(connector.extract("events", WINDOW))
    assert "ORDER BY `event_ts`, `id`" in driver.sessions[0].queries[1][0]


def test_dropped_property_raises_naming_stream_label_and_column_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = _install(monkeypatch, script=[[{"bad": 1, "missing": ["payload"]}]])
    with pytest.raises(ValueError) as excinfo:
        list(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "'Event'" in message
    assert "payload" in message
    session = driver.sessions[0]
    assert len(session.queries) == 1  # the main query was never issued
    assert session.closed
    assert driver.closed


# --- value normalization -----------------------------------------------------


def test_neo4j_datetime_is_normalized_to_tz_aware_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    neo4j_ts = DateTime(2026, 1, 1, 10, 30, tzinfo=UTC)
    _install(monkeypatch, rows=[{**ROWS[0], "event_ts": neo4j_ts}])
    batch = next(iter(_connector().extract("events", WINDOW)))
    assert batch.schema.field("event_ts").type.tz == "UTC"
    assert batch.to_pylist()[0]["event_ts"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
