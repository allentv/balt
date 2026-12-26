"""Unit tests for the BigQuery connector: checklist cases + drift scenarios.

The client SDK (google-cloud-bigquery) is a dev dependency; the connector's
``client_factory`` seam injects a fake client so no ADC credentials or
network access is involved. The four-case checklist (populated / empty /
idempotent / error) is joined by the fifth schema-drift case from AGENTS.md.
"""

import sys
from datetime import datetime, timezone
from typing import Any

import google.api_core.exceptions
import pyarrow as pa
import pytest

from balt.connectors.bigquery import BigQueryConnector, BigQueryStream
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
def _no_bq_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_BIGQUERY_PROJECT", raising=False)
    monkeypatch.delenv("BALT_BIGQUERY_LOCATION", raising=False)


class _FakeClient:
    """Captures the submitted query/job config; replays rows or raises on result()."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        result_error: Exception | None,
        log: dict[str, Any],
    ) -> None:
        self._rows = rows
        self._result_error = result_error
        self._log = log

    def query(self, query: str, job_config: Any | None = None) -> Any:
        self._log["query"] = query
        self._log["job_config"] = job_config
        rows, result_error = self._rows, self._result_error

        class _Job:
            def result(self) -> Any:
                if result_error is not None:
                    raise result_error
                return iter(rows)

        return _Job()


def _install(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]] | None = None,
    *,
    result_error: Exception | None = None,
) -> dict[str, Any]:
    """Install a fake client factory; the returned log records query and config."""
    log: dict[str, Any] = {}
    fake = _FakeClient(ROWS if rows is None else rows, result_error, log)

    def factory(project: str | None, location: str | None) -> _FakeClient:
        log["project"] = project
        log["location"] = location
        return fake

    log["factory"] = factory
    return log


def _connector(
    log: dict[str, Any], project: str | None = "gate-project"
) -> BigQueryConnector:
    spec = StreamSpec(
        name="events",
        schema=SCHEMA,
        primary_key=("id",),
        partition_by=("event_date",),
    )
    return BigQueryConnector(
        project,
        streams=(BigQueryStream(spec=spec, table="balt_data.events", time_column="event_ts"),),
        client_factory=log["factory"],
    )


# --- configuration ----------------------------------------------------------


def test_env_project_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BIGQUERY_PROJECT", "env-project")
    log = _install(monkeypatch)
    list(_connector(log, project=None).extract("events", WINDOW))
    assert log["project"] == "env-project"


def test_constructor_project_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BIGQUERY_PROJECT", "env-project")
    log = _install(monkeypatch)
    list(_connector(log, project="ctor-project").extract("events", WINDOW))
    assert log["project"] == "ctor-project"


def test_env_location_flows_to_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BIGQUERY_LOCATION", "europe-west1")
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    assert log["location"] == "europe-west1"


def test_unknown_stream_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    with pytest.raises(KeyError, match="unknown stream"):
        _connector(log).extract("nope", WINDOW)


# --- window semantics -------------------------------------------------------


def test_window_bounds_are_parameterized_and_half_open(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    query = log["query"]
    assert ">= @balt_start" in query
    assert "< @balt_end" in query
    assert "<= @" not in query
    params = {p.name: p.value for p in log["job_config"].query_parameters}
    assert params == {"balt_start": WINDOW.start, "balt_end": WINDOW.end}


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
    assert first == second == ROWS


def test_reruns_bypass_the_query_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    assert log["job_config"].use_query_cache is False


def test_order_by_makes_emission_deterministic(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    assert "ORDER BY `id`" in log["query"]  # primary key wins the tie-break


# --- batching ---------------------------------------------------------------


def test_multi_round_fetching_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=ROWS * 3)
    monkeypatch.setattr("balt.connectors.bigquery.connector._BATCH_ROWS", 2)
    batches = list(_connector(log).extract("events", WINDOW))
    assert len(batches) == 3  # 6 rows at 2 rows per emitted batch
    for batch in batches:
        assert batch.schema.equals(SCHEMA, check_metadata=False)


# --- failure translation -----------------------------------------------------


def test_missing_sdk_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", None)
    log = _install(monkeypatch)
    with pytest.raises(ImportError, match=r"balt-etl\[bigquery\]"):
        _connector(log).extract("events", WINDOW)


def test_query_failure_is_chained(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(
        monkeypatch,
        result_error=google.api_core.exceptions.GoogleAPICallError("access denied"),
    )
    with pytest.raises(ConnectionError, match="access denied") as excinfo:
        list(_connector(log).extract("events", WINDOW))
    assert isinstance(excinfo.value.__cause__, google.api_core.exceptions.GoogleAPICallError)


def test_missing_table_identifies_stream_and_table(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(
        monkeypatch,
        result_error=google.api_core.exceptions.NotFound(
            "Not found: Table balt_data.events"
        ),
    )
    with pytest.raises(ValueError) as excinfo:
        list(_connector(log).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "balt_data.events" in message
    assert isinstance(excinfo.value.__cause__, google.api_core.exceptions.NotFound)


def test_unrecognized_name_maps_to_missing_declared_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = _install(
        monkeypatch,
        result_error=google.api_core.exceptions.BadRequest(
            "Unrecognized name: payload at [1:60]"
        ),
    )
    with pytest.raises(ValueError, match="payload") as excinfo:
        list(_connector(log).extract("events", WINDOW))
    assert "balt_data.events" in str(excinfo.value)


def test_invalid_table_id_rejected_before_any_query(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    spec = StreamSpec(name="events", schema=SCHEMA)
    connector = BigQueryConnector(
        "gate-project",
        streams=(BigQueryStream(spec=spec, table="balt;DROP TABLE x", time_column="event_ts"),),
        client_factory=log["factory"],
    )
    with pytest.raises(ValueError, match="invalid BigQuery table id"):
        list(connector.extract("events", WINDOW))
    assert "query" not in log  # rejected before the client was ever used


# --- schema drift ------------------------------------------------------------


def test_source_gained_column_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=[{**ROWS[0], "newly_added_col": "ignored"}])
    batches = list(_connector(log).extract("events", WINDOW))
    assert batches[0].schema.equals(SCHEMA, check_metadata=False)
    assert "newly_added_col" not in batches[0].schema.names


def test_projection_reads_only_declared_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    list(_connector(log).extract("events", WINDOW))
    select_list, _sep, _rest = log["query"].partition(" FROM ")
    assert select_list == "SELECT `id`, `event_date`, `event_ts`, `payload`"
    assert "*" not in select_list


def test_dropped_column_raises_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    # a row missing a declared field stands in for the source dropping it:
    # the query itself would fail server-side, the KeyError path guards rows
    log = _install(monkeypatch, rows=[{k: v for k, v in ROWS[0].items() if k != "payload"}])
    collected: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="payload") as excinfo:
        for batch in _connector(log).extract("events", WINDOW):
            collected.append(batch)
    assert collected == []  # never NULL-filled, never emptied
    assert "'payload'" in str(excinfo.value)


def test_incompatible_retyped_values_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch, rows=[{**ROWS[0], "id": "not-an-int"}])
    with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError, ValueError, TypeError)):
        list(_connector(log).extract("events", WINDOW))


def test_compatible_values_emit_declared_types(monkeypatch: pytest.MonkeyPatch) -> None:
    log = _install(monkeypatch)
    batch = next(iter(_connector(log).extract("events", WINDOW)))
    assert batch.schema.equals(SCHEMA, check_metadata=False)
    assert batch.schema.field("event_ts").type.tz == "UTC"
