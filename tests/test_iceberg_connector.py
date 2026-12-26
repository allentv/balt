"""Unit tests for the Iceberg connector: checklist cases + drift scenarios.

pyiceberg (the ``iceberg`` extra) is a dev dependency; the connector's
``_load_catalog`` seam is monkeypatched so no catalog, network, or
credentials are involved. Expressions and schemas are real pyiceberg
objects; the scan is a fake capturing ``(row_filter, selected_fields)``
and replaying a scripted Arrow table. The four-case checklist (populated /
empty / idempotent / error) is joined by the fifth schema-drift case from
AGENTS.md.
"""

import sys
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
import pytest
from pyiceberg import exceptions
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

import balt.connectors.iceberg.connector as connector_module
from balt.connectors.iceberg import IcebergConnector, IcebergStream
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
        "id": 2,
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 11, 30, tzinfo=UTC),
        "payload": "b",
    },
    {
        "id": 1,
        "event_date": "2026-01-01",
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "payload": "a",
    },
]
# the source returns rows out of primary-key order; the house order rule sorts them
EXPECTED = [ROWS[1], ROWS[0]]

_FIELD_TYPES: dict[str, Any] = {
    "id": LongType(),
    "event_date": StringType(),
    "event_ts": TimestamptzType(),
    "payload": StringType(),
    "newly_added_col": StringType(),
}


def _source_schema(*names: str) -> Schema:
    return Schema(
        *[
            NestedField(index + 1, name, _FIELD_TYPES[name], required=False)
            for index, name in enumerate(names)
        ]
    )


class _FakeScan:
    def __init__(self, table: "_FakeTable") -> None:
        self._table = table

    def to_arrow(self) -> pa.Table:
        self._table.scan_calls += 1
        if self._table.scan_error is not None:
            raise self._table.scan_error
        return pa.Table.from_pylist(self._table.rows, schema=self._table.source_arrow_schema)


class _FakeTable:
    """Scripted Iceberg table: real pyiceberg Schema, fake scan."""

    def __init__(
        self,
        field_names: tuple[str, ...],
        rows: list[dict[str, Any]],
        source_arrow_schema: pa.Schema,
        scan_error: Exception | None = None,
    ) -> None:
        self._schema = _source_schema(*field_names)
        self.rows = rows
        self.source_arrow_schema = source_arrow_schema
        self.scan_error = scan_error
        self.scan_calls = 0
        self.scan_kwargs: dict[str, Any] | None = None

    def schema(self) -> Schema:
        return self._schema

    def scan(self, **kwargs: Any) -> _FakeScan:
        self.scan_kwargs = kwargs
        return _FakeScan(self)


class _FakeCatalog:
    def __init__(self, table: _FakeTable, load_error: Exception | None) -> None:
        self.table = table
        self._load_error = load_error
        self.loaded: list[str] = []

    def load_table(self, identifier: str) -> _FakeTable:
        self.loaded.append(identifier)
        if self._load_error is not None:
            raise self._load_error
        return self.table


def _install(
    monkeypatch: pytest.MonkeyPatch,
    *,
    field_names: tuple[str, ...] = ("id", "event_date", "event_ts", "payload"),
    rows: list[dict[str, Any]] | None = None,
    source_arrow_schema: pa.Schema | None = None,
    load_error: Exception | None = None,
    scan_error: Exception | None = None,
) -> dict[str, Any]:
    """Patch the connector's _load_catalog seam; return the fake catalog + call log."""
    table = _FakeTable(
        field_names,
        ROWS if rows is None else rows,
        SCHEMA if source_arrow_schema is None else source_arrow_schema,
        scan_error,
    )
    catalog = _FakeCatalog(table, load_error)
    log: dict[str, Any] = {"catalog": catalog, "table": table}

    def fake_load(name: str, config: dict[str, str]) -> _FakeCatalog:
        log["name"] = name
        log["config"] = config
        return catalog

    monkeypatch.setattr(connector_module, "_load_catalog", fake_load)
    return log


def _connector(
    catalog_name: str | None = "gate-catalog",
    catalog_config: dict[str, str] | None = None,
) -> IcebergConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return IcebergConnector(
        catalog_name,
        catalog_config,
        streams=(IcebergStream(spec=spec, table="analytics.events", time_column="event_ts"),),
    )


@pytest.fixture(autouse=True)
def _no_catalog_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_ICEBERG_CATALOG", raising=False)


# --- configuration ----------------------------------------------------------


def test_env_catalog_name_used_when_constructor_omits_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ICEBERG_CATALOG", "env-catalog")
    log = _install(monkeypatch)
    list(_connector(catalog_name=None).extract("events", WINDOW))
    assert log["name"] == "env-catalog"
    assert log["catalog"].loaded == ["analytics.events"]


def test_constructor_catalog_name_overrides_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_ICEBERG_CATALOG", "env-catalog")
    log = _install(monkeypatch)
    list(_connector(catalog_name="ctor-catalog").extract("events", WINDOW))
    assert log["name"] == "ctor-catalog"


def test_catalog_config_reaches_load_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    config = {"type": "rest", "uri": "https://example.test/iceberg"}
    list(_connector(catalog_config=config).extract("events", WINDOW))
    assert log["config"] == config


def test_missing_catalog_name_names_environment_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(monkeypatch)
    with pytest.raises(ValueError, match="BALT_ICEBERG_CATALOG"):
        _connector(catalog_name=None).extract("events", WINDOW)
    assert log["catalog"].loaded == []  # failed before the catalog was touched


def test_invalid_table_identifier_rejected_before_catalog_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(monkeypatch)
    spec = StreamSpec(name="events", schema=SCHEMA)
    connector = IcebergConnector(
        "gate-catalog",
        streams=(IcebergStream(spec=spec, table="bad; DROP TABLE x", time_column="event_ts"),),
    )
    with pytest.raises(ValueError, match="invalid Iceberg table id"):
        list(connector.extract("events", WINDOW))
    assert log["catalog"].loaded == []


def test_unknown_stream_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    with pytest.raises(KeyError, match="unknown stream"):
        _connector().extract("nope", WINDOW)


# --- window semantics and projection ---------------------------------------


def test_window_bounds_are_half_open_expressions(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector().extract("events", WINDOW))
    expression = log["table"].scan_kwargs["row_filter"]
    assert isinstance(expression, And)
    lower, upper = expression.left, expression.right
    assert isinstance(lower, GreaterThanOrEqual) and isinstance(upper, LessThan)
    assert "event_ts" in str(lower.term) and "event_ts" in str(upper.term)
    # bounds come from the window argument, converted to epoch micros
    assert lower.literal.value == int(WINDOW.start.timestamp() * 1_000_000)
    assert upper.literal.value == int(WINDOW.end.timestamp() * 1_000_000)


def test_projection_selects_exactly_the_declared_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(monkeypatch, field_names=("id", "event_date", "event_ts", "payload"))
    list(_connector().extract("events", WINDOW))
    selected = log["table"].scan_kwargs["selected_fields"]
    assert selected == ("id", "event_date", "event_ts", "payload")
    assert "*" not in selected


def test_populated_window_passes_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_idempotent_rerun_emits_identical_sorted_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(monkeypatch)
    connector = _connector()

    def rows_of(*batches: pa.RecordBatch) -> list[dict[str, Any]]:
        return [row for batch in batches for row in batch.to_pylist()]

    first = rows_of(*connector.extract("events", WINDOW))
    second = rows_of(*connector.extract("events", WINDOW))
    # primary-key order despite the source returning rows out of order
    assert first == second == EXPECTED


# --- batching ---------------------------------------------------------------


def test_multi_round_batching_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr(connector_module, "_BATCH_ROWS", 2)
    batches = list(_connector().extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per emitted batch
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)


# --- failure translation -----------------------------------------------------


def test_missing_sdk_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    _install(monkeypatch)
    with pytest.raises(ImportError, match=r"balt-etl\[iceberg\]"):
        _connector().extract("events", WINDOW)


def test_missing_table_identifies_stream_and_table(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(
        monkeypatch,
        load_error=exceptions.NoSuchTableError("Not found: analytics.events"),
    )
    with pytest.raises(ValueError) as excinfo:
        list(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "analytics.events" in message
    assert isinstance(excinfo.value.__cause__, exceptions.NoSuchTableError)
    assert log["table"].scan_calls == 0


def test_catalog_request_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, load_error=exceptions.RESTError("endpoint unreachable"))
    with pytest.raises(ConnectionError, match="endpoint unreachable") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, exceptions.RESTError)


def test_scan_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, scan_error=exceptions.RESTError("scan exploded"))
    with pytest.raises(ConnectionError, match="iceberg scan failed") as excinfo:
        list(_connector().extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, exceptions.RESTError)


# --- schema drift ------------------------------------------------------------


def test_source_gained_column_leaves_stream_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_schema = SCHEMA.append(pa.field("newly_added_col", pa.string()))
    _install(
        monkeypatch,
        field_names=("id", "event_date", "event_ts", "payload", "newly_added_col"),
        rows=[{**ROWS[0], "newly_added_col": "ignored"}],
        source_arrow_schema=source_schema,
    )
    batches = list(_connector().extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_declared_column_missing_raises_before_any_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(monkeypatch, field_names=("id", "event_date", "event_ts"))
    with pytest.raises(ValueError) as excinfo:
        list(_connector().extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "payload" in message
    assert "analytics.events" in message
    assert log["table"].scan_calls == 0  # raised before the scan, zero batches


def test_dropped_column_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, field_names=("id", "event_date", "event_ts"))
    collected: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="payload"):
        for batch in _connector().extract("events", WINDOW):
            collected.append(batch)
    assert collected == []  # never NULL-filled, never emptied
    assert log["table"].scan_calls == 0


def test_incompatible_retyped_values_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, rows=[{**ROWS[0], "id": "not-an-int"}])
    with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError, ValueError, TypeError)):
        list(_connector().extract("events", WINDOW))


# --- timestamp normalization --------------------------------------------------


def test_naive_source_timestamps_are_utc_anchored(monkeypatch: pytest.MonkeyPatch) -> None:
    # an Iceberg `timestamp` (no tz) column arrives naive; Iceberg stores UTC
    naive_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("event_date", pa.string()),
            pa.field("event_ts", pa.timestamp("us")),  # no tz on the source
            pa.field("payload", pa.string()),
        ]
    )
    _install(
        monkeypatch,
        rows=[
            {
                "id": 1,
                "event_date": "2026-01-01",
                "event_ts": datetime(2026, 1, 1, 10, 30),  # naive UTC wall time
                "payload": "a",
            }
        ],
        source_arrow_schema=naive_schema,
    )
    batch = next(iter(_connector().extract("events", WINDOW)))
    assert batch.schema.equals(SCHEMA, check_metadata=False)
    value = batch.to_pylist()[0]["event_ts"]
    assert value.tzinfo is not None
    assert value.utcoffset().total_seconds() == 0
