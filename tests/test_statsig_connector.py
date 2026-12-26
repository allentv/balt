"""Unit tests for the Statsig connector: AGENTS.md's five mandated cases.

``/console/v1/*`` is reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved. The
five-case checklist (populated / empty / idempotent / error / schema drift)
is joined by the window, pagination, request-construction, and configuration
cases from this change's tasks (design.md Decision 12).
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.statsig import (
    AUDIT_LOGS_SPEC,
    CONFIGS_SPEC,
    GATES_SPEC,
    StatsigConnector,
    StatsigSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec, to_table
from balt.testing import assert_connector_contract

API_KEY = "sanitized-console-api-key"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_ENDPOINT_PATHS = {
    "gates": "/console/v1/gates",
    "configs": "/console/v1/dynamic_configs",
    "audit_logs": "/console/v1/audit_logs",
}


def _ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _gate(gate_id: str, created: datetime, *, last_modified: datetime | None = None, **extra: Any) -> dict[str, Any]:
    """One sanitized gate payload; every declared source key is present (nullable ones may be None)."""
    record: dict[str, Any] = {
        "id": gate_id,
        "name": f"Gate {gate_id}",
        "idType": "userID",
        "tags": ["tag-a"],
        "rules": [{"name": "everyone", "passPercentage": 100}],
        "creatorID": "creator-1",
        "creatorName": "Ada",
        "lastModifierID": None,
        "lastModifierName": None,
        "version": 1,
        "createdTime": _ms(created),
        "lastModifiedTime": None if last_modified is None else _ms(last_modified),
        # undeclared source fields the connector must drop:
        "permalink": f"https://console.statsig.com/company/gates/{gate_id}",
        "targetApps": [],
        "holdoutIDs": [],
        "checksPerHour": 0,
    }
    record.update(extra)
    return record


def _config(
    config_id: str, created: datetime, *, last_modified: datetime | None = None, **extra: Any
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": config_id,
        "name": f"Config {config_id}",
        "idType": "userID",
        "defaultValue": {"fallback": True},
        "tags": ["tag-b"],
        "rules": [],
        "creatorID": "creator-1",
        "creatorName": "Ada",
        "lastModifierID": None,
        "lastModifierName": None,
        "version": 2,
        "createdTime": _ms(created),
        "lastModifiedTime": None if last_modified is None else _ms(last_modified),
        "permalink": f"https://console.statsig.com/company/dynamic_configs/{config_id}",
        "targetApps": [],
        "holdoutIDs": [],
    }
    record.update(extra)
    return record


def _audit(entry_id: str, when: datetime, **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": entry_id,
        "name": "test_gate",
        "changeLog": "Edited Gate",
        "actionType": "gate_update",
        "date": when.strftime("%Y-%m-%d"),
        "time": when.strftime("%H:%M:%S"),
        "updatedBy": "Ada",
        "updatedByUserID": "user-1",
        "modifierEmail": "ada@example.com",
        "changes": {"rules": {"new": [{"b": 1, "a": 2}], "old": []}},
        "tags": ["tag-a"],
        "targetAppIDs": ["app-1"],
    }
    record.update(extra)
    return record


def _envelope(data: list[dict[str, Any]], *, next_page: str | None = None) -> TransportResponse:
    payload = {
        "message": "Listed successfully.",
        "data": data,
        "pagination": {
            "itemsPerPage": 10,
            "pageNumber": 1,
            "nextPage": next_page,
            "previousPage": None,
            "totalItems": len(data),
        },
    }
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(status: int, message: str) -> TransportResponse:
    return TransportResponse(status=status, body=json.dumps({"status": status, "message": message}))


class _FakeTransport:
    """Records every call; replays canned responses routed by URL path (last response sticks)."""

    def __init__(
        self,
        routes: dict[str, list[TransportResponse]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._routes = {path: list(responses) for path, responses in (routes or {}).items()}
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        responses = self._routes.get(urlparse(url).path)
        if not responses:
            return _envelope([])  # default: an empty window for every stream
        return responses.pop(0) if len(responses) > 1 else responses[0]


def _connector(transport: _FakeTransport | None = None) -> StatsigConnector:
    return StatsigConnector(API_KEY, transport=transport if transport is not None else _FakeTransport())


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _query(call: tuple[str, dict[str, str]]) -> dict[str, list[str]]:
    return parse_qs(urlparse(call[0]).query)


GATES_IN_WINDOW = [
    _gate("a_gate", datetime(2026, 1, 1, 10, 15, tzinfo=UTC)),
    _gate("b_gate", datetime(2026, 1, 1, 9, 0, tzinfo=UTC), last_modified=datetime(2026, 1, 1, 11, 30, tzinfo=UTC)),
]
CONFIGS_IN_WINDOW = [
    _config("a_config", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
]
AUDIT_IN_WINDOW = [
    _audit("entry-2", datetime(2026, 1, 1, 11, 30, tzinfo=UTC)),
    _audit("entry-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
]


def _populated_routes() -> dict[str, list[TransportResponse]]:
    return {
        "/console/v1/gates": [_envelope(GATES_IN_WINDOW)],
        "/console/v1/dynamic_configs": [_envelope(CONFIGS_IN_WINDOW)],
        "/console/v1/audit_logs": [_envelope(AUDIT_IN_WINDOW)],
    }


@pytest.fixture(autouse=True)
def _no_statsig_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_STATSIG_API_KEY", raising=False)


# --- settings and configuration (2.1) ----------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_STATSIG_API_KEY", "env-console-key")
    settings = StatsigSettings()  # no connector arguments involved
    assert settings.api_key == "env-console-key"
    description = StatsigSettings.model_fields["api_key"].description or ""
    assert "BALT_STATSIG_API_KEY" in description


def test_env_key_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_STATSIG_API_KEY", "env-console-key")
    transport = _FakeTransport()
    list(StatsigConnector(transport=transport).extract("gates", WINDOW))
    assert transport.calls[0][1]["STATSIG-API-KEY"] == "env-console-key"


def test_constructor_key_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_STATSIG_API_KEY", "env-console-key")
    transport = _FakeTransport()
    list(_connector(transport).extract("gates", WINDOW))
    assert transport.calls[0][1]["STATSIG-API-KEY"] == API_KEY


@pytest.mark.parametrize("api_key", [None, ""])
def test_missing_config_names_environment_variable(api_key: str | None) -> None:
    connector = StatsigConnector(api_key, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_STATSIG_API_KEY"):
        connector.extract("gates", WINDOW)


# --- streams (1.2) ------------------------------------------------------------


def test_streams_declares_exactly_the_three_fixed_specs() -> None:
    assert _connector().streams() == (GATES_SPEC, CONFIGS_SPEC, AUDIT_LOGS_SPEC)
    for spec in (GATES_SPEC, CONFIGS_SPEC, AUDIT_LOGS_SPEC):
        assert spec.primary_key == ("id",)
        assert spec.partition_by == ("event_date",)
        assert spec.schema.field("event_date").type == pa.date32()
        for column in spec.schema:
            if isinstance(column.type, pa.TimestampType):
                assert column.type.tz == "UTC"


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    for name in ("'audit_logs'", "'configs'", "'gates'"):
        assert name in str(excinfo.value)


def test_stream_spec_rejects_violating_schemas_at_construction() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("t", pa.timestamp("us"))]),
            partition_by=("t",),
        )
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            primary_key=("id",),
            partition_by=("event_date",),
        )


# --- request construction (2.1, 2.2) ------------------------------------------


def test_requests_carry_host_and_required_headers() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("gates", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "statsigapi.net"
    assert parsed.path == "/console/v1/gates"
    assert headers["STATSIG-API-KEY"] == API_KEY
    assert headers["STATSIG-API-VERSION"] == "20240601"


def test_gates_request_carries_paging_and_include_archived() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("gates", WINDOW))
    query = _query(transport.calls[0])
    assert query["limit"] == ["10"]
    assert query["page"] == ["1"]
    assert query["includeArchived"] == ["true"]


def test_configs_request_omits_undocumented_include_archived() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("configs", WINDOW))
    query = _query(transport.calls[0])
    assert query["limit"] == ["10"]
    assert query["page"] == ["1"]
    assert "includeArchived" not in query


# --- window semantics: gates/configs (2.2) ------------------------------------


def test_boundary_gates_kept_at_start_dropped_at_end() -> None:
    gates = [
        _gate("g1", datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
        _gate("g2", datetime(2026, 1, 1, 10, 0, tzinfo=UTC)),
        _gate("g3", datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
        _gate("g4", datetime(2026, 1, 1, 12, 0, tzinfo=UTC)),
    ]
    transport = _FakeTransport({"/console/v1/gates": [_envelope(gates)]})
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert [row["id"] for row in rows] == ["g2", "g3"]


def test_never_modified_gate_falls_back_to_created_time() -> None:
    gate = _gate("fresh", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))  # lastModifiedTime: None
    transport = _FakeTransport({"/console/v1/gates": [_envelope([gate])]})
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert len(rows) == 1
    assert rows[0]["created_time"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["last_modified_time"] is None
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_gate_modified_outside_window_is_excluded() -> None:
    gates = [
        # effective change time = lastModifiedTime, both outside [10:00, 12:00)
        _gate(
            "early",
            datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            last_modified=datetime(2026, 1, 1, 9, 30, tzinfo=UTC),
        ),
        _gate(
            "at_end",
            datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            last_modified=datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        ),
        _gate(
            "at_start",
            datetime(2026, 1, 1, 9, 0, tzinfo=UTC),
            last_modified=datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        ),
    ]
    transport = _FakeTransport({"/console/v1/gates": [_envelope(gates)]})
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert [row["id"] for row in rows] == ["at_start"]


def test_record_with_missing_or_unparsable_time_is_excluded() -> None:
    gates = [
        _gate("valid", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
        _gate(
            "unparsable",
            datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            createdTime="not-a-number",
            lastModifiedTime=None,
        ),
        _gate("absent", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
    ]
    del gates[2]["createdTime"]
    transport = _FakeTransport({"/console/v1/gates": [_envelope(gates)]})
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert [row["id"] for row in rows] == ["valid"]


def test_configs_share_the_effective_change_time_rule() -> None:
    configs = [
        _config("c_fresh", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
        _config(
            "c_stale",
            datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
            last_modified=datetime(2026, 1, 1, 8, 0, tzinfo=UTC),
        ),
        _config("c_out", datetime(2026, 1, 1, 13, 0, tzinfo=UTC)),
    ]
    transport = _FakeTransport({"/console/v1/dynamic_configs": [_envelope(configs)]})
    rows = _rows_of(_connector(transport).extract("configs", WINDOW))
    assert [row["id"] for row in rows] == ["c_fresh"]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    gates = [
        _gate("old", datetime(2023, 6, 15, 8, 0, tzinfo=UTC)),
        _gate("newer", datetime(2023, 6, 16, 8, 0, tzinfo=UTC)),  # outside the window
    ]
    transport = _FakeTransport({"/console/v1/gates": [_envelope(gates)]})
    rows = _rows_of(_connector(transport).extract("gates", window))
    assert [row["id"] for row in rows] == ["old"]


# --- pagination (2.2, 2.3) ----------------------------------------------------


def test_multi_page_pagination_emits_every_record() -> None:
    transport = _FakeTransport(
        {
            "/console/v1/gates": [
                _envelope([_gate("g1", datetime(2026, 1, 1, 10, 5, tzinfo=UTC))], next_page="statsigapi.net/page=2"),
                _envelope([_gate("g2", datetime(2026, 1, 1, 10, 15, tzinfo=UTC))]),
            ]
        }
    )
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert [row["id"] for row in rows] == ["g1", "g2"]
    assert len(transport.calls) == 2
    assert _query(transport.calls[0])["page"] == ["1"]
    assert _query(transport.calls[1])["page"] == ["2"]


def test_pagination_stops_when_next_page_is_null() -> None:
    transport = _FakeTransport(
        {"/console/v1/gates": [_envelope([_gate("g1", datetime(2026, 1, 1, 10, 5, tzinfo=UTC))])]}
    )
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert len(rows) == 1
    assert len(transport.calls) == 1


def test_pagination_stops_on_empty_data_even_with_next_page() -> None:
    transport = _FakeTransport(
        {"/console/v1/gates": [_envelope([], next_page="statsigapi.net/page=2")]}
    )
    assert list(_connector(transport).extract("gates", WINDOW)) == []
    assert len(transport.calls) == 1


def test_gates_sort_by_id_regardless_of_page_order() -> None:
    transport = _FakeTransport(
        {
            "/console/v1/gates": [
                _envelope(
                    [_gate("z_gate", datetime(2026, 1, 1, 10, 5, tzinfo=UTC))],
                    next_page="statsigapi.net/page=2",
                ),
                _envelope([_gate("a_gate", datetime(2026, 1, 1, 10, 15, tzinfo=UTC))]),
            ]
        }
    )
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert [row["id"] for row in rows] == ["a_gate", "z_gate"]


# --- audit logs (2.3) ----------------------------------------------------------


def test_audit_request_carries_window_derived_date_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("audit_logs", WINDOW))
    query = _query(transport.calls[0])
    assert query["startDate"] == ["2026-01-01"]
    assert query["endDate"] == ["2026-01-01"]
    assert query["limit"] == ["10"]

    cross_midnight = ExtractWindow(
        start=datetime(2026, 1, 1, 22, tzinfo=UTC),
        end=datetime(2026, 1, 2, 2, tzinfo=UTC),
    )
    transport = _FakeTransport()
    list(_connector(transport).extract("audit_logs", cross_midnight))
    query = _query(transport.calls[0])
    assert query["startDate"] == ["2026-01-01"]
    assert query["endDate"] == ["2026-01-02"]


def test_audit_inclusive_server_dates_corrected_client_side() -> None:
    entries = [
        _audit("e-0959", datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
        _audit("e-start", datetime(2026, 1, 1, 10, 0, tzinfo=UTC)),
        _audit("e-1159", datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
        _audit("e-end", datetime(2026, 1, 1, 12, 0, tzinfo=UTC)),
    ]
    transport = _FakeTransport({"/console/v1/audit_logs": [_envelope(entries)]})
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert [row["id"] for row in rows] == ["e-start", "e-1159"]


def test_audit_unparsable_or_missing_date_time_excludes_the_record() -> None:
    entries = [
        _audit("e-valid", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
        _audit("e-bad-date", datetime(2026, 1, 1, 10, 30, tzinfo=UTC), date="not-a-date"),
        _audit("e-bad-time", datetime(2026, 1, 1, 10, 30, tzinfo=UTC), time="noon"),
        _audit("e-no-time", datetime(2026, 1, 1, 10, 45, tzinfo=UTC)),
    ]
    del entries[3]["time"]  # record-level absence: excluded, not schema drift
    transport = _FakeTransport({"/console/v1/audit_logs": [_envelope(entries)]})
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert [row["id"] for row in rows] == ["e-valid"]
    assert rows[0]["event_time"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)


def test_audit_documented_date_time_formats_parse_as_utc() -> None:
    entries = [
        _audit(
            "e-docs",
            datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
            date="Thu Jan 01 2026",
            time="10:30:00 GMT+0000 (Coordinated Universal Time)",
        ),
        _audit("e-non-utc", datetime(2026, 1, 1, 10, 30, tzinfo=UTC), time="10:30:00 GMT+0100 (Central European Time)"),
    ]
    transport = _FakeTransport({"/console/v1/audit_logs": [_envelope(entries)]})
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert [row["id"] for row in rows] == ["e-docs"]
    assert rows[0]["event_time"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)


def test_audit_multi_page_termination_and_deterministic_order() -> None:
    transport = _FakeTransport(
        {
            "/console/v1/audit_logs": [
                _envelope([_audit("e-2", datetime(2026, 1, 1, 11, 30, tzinfo=UTC))], next_page="statsigapi.net/page=2"),
                _envelope([_audit("e-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))]),
            ]
        }
    )
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert [row["id"] for row in rows] == ["e-1", "e-2"]
    assert len(transport.calls) == 2
    for call in transport.calls:
        query = _query(call)
        assert query["startDate"] == ["2026-01-01"]
        assert query["endDate"] == ["2026-01-01"]


# --- batching and determinism (2.2, 2.4) --------------------------------------


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.statsig.connector._BATCH_ROWS", 2)
    gates = [_gate(f"g{i}", datetime(2026, 1, 1, 10, i + 1, tzinfo=UTC)) for i in range(5)]
    transport = _FakeTransport({"/console/v1/gates": [_envelope(gates)]})
    batches = list(_connector(transport).extract("gates", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(GATES_SPEC.schema, check_metadata=False)


def test_json_columns_serialize_canonically() -> None:
    gate = _gate(
        "g-json",
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        rules=[{"name": "r", "conditions": [{"operator": "gt", "field": "age"}]}],
    )
    config = _config(
        "c-json",
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        defaultValue={"b": 1, "a": {"z": 1, "y": 2}},
    )
    transport = _FakeTransport(
        {
            "/console/v1/gates": [_envelope([gate])],
            "/console/v1/dynamic_configs": [_envelope([config])],
        }
    )
    gate_row = _rows_of(_connector(transport).extract("gates", WINDOW))[0]
    config_row = _rows_of(_connector(transport).extract("configs", WINDOW))[0]
    assert gate_row["rules"] == '[{"conditions":[{"field":"age","operator":"gt"}],"name":"r"}]'
    assert config_row["default_value"] == '{"a":{"y":2,"z":1},"b":1}'
    # canonical JSON is stable: reruns serialize byte-identically
    again = _rows_of(_connector(transport).extract("configs", WINDOW))[0]
    assert again["default_value"] == config_row["default_value"]


# --- the five mandated cases ---------------------------------------------------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema, for all three streams."""
    transport = _FakeTransport(_populated_routes())
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"gates": 2, "configs": 1, "audit_logs": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty pages
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"gates": 0, "configs": 0, "audit_logs": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(_FakeTransport(_populated_routes()))
    for stream in ("gates", "configs", "audit_logs"):
        first = _rows_of(connector.extract(stream, WINDOW))
        second = _rows_of(connector.extract(stream, WINDOW))
        assert first == second
    assert [row["id"] for row in _rows_of(connector.extract("gates", WINDOW))] == [
        "a_gate",
        "b_gate",
    ]
    assert [row["id"] for row in _rows_of(connector.extract("audit_logs", WINDOW))] == [
        "entry-1",
        "entry-2",
    ]


@pytest.mark.parametrize("stream", ["gates", "configs", "audit_logs"])
def test_4a_401_raises_with_console_key_cause_and_zero_batches(stream: str) -> None:
    """Case 4 — HTTP 401 is actionable and emits nothing."""
    transport = _FakeTransport({_ENDPOINT_PATHS[stream]: [_error(401, "Invalid API key")]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract(stream, WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "Console API key" in message
    assert "Invalid API key" in message
    assert emitted == []
    assert len(transport.calls) == 1


def test_4b_429_raises_with_response_message_and_no_retry() -> None:
    """Case 4 — HTTP 429 surfaces the message; no in-process retry happens."""
    transport = _FakeTransport(
        {"/console/v1/gates": [_error(429, "Too many requests. Try again later.")]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("gates", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "Too many requests. Try again later." in message
    assert emitted == []
    assert len(transport.calls) == 1  # no automatic retry


def test_4c_403_names_missing_role_scope() -> None:
    transport = _FakeTransport({"/console/v1/gates": [_error(403, "Forbidden resource")]})
    with pytest.raises(PermissionError) as excinfo:
        list(_connector(transport).extract("gates", WINDOW))
    message = str(excinfo.value)
    assert "403" in message
    assert "role scope" in message
    assert "Forbidden resource" in message


def test_4d_missing_config_raises_with_zero_batches() -> None:
    """Case 4 — missing configuration names BALT_STATSIG_API_KEY and emits nothing."""
    connector = StatsigConnector(transport=_FakeTransport())
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_STATSIG_API_KEY"):
        emitted.extend(connector.extract("gates", WINDOW))
    assert emitted == []


@pytest.mark.parametrize(
    "body",
    [
        "<html>not json</html>",
        '["not", "an", "object"]',
        json.dumps({"error": "bad request"}),
        json.dumps({"message": "ok", "data": "not a list"}),
    ],
)
def test_4e_malformed_body_raises_value_error_naming_endpoint(body: str) -> None:
    """Case 4 — wrong-shape bodies raise naming the endpoint, with zero batches."""
    transport = _FakeTransport({"/console/v1/gates": [TransportResponse(status=200, body=body)]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="/console/v1/gates"):
        emitted.extend(_connector(transport).extract("gates", WINDOW))
    assert emitted == []


def test_4f_connection_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("connection refused"))
    with pytest.raises(ConnectionError, match="connection refused") as excinfo:
        list(_connector(transport).extract("gates", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_4g_server_error_raises_with_status_and_message() -> None:
    transport = _FakeTransport({"/console/v1/gates": [_error(500, "Internal server error")]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("gates", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "/console/v1/gates" in message
    assert "Internal server error" in message
    assert emitted == []


def test_5a_extra_source_fields_leave_the_stream_unchanged() -> None:
    """Case 5a — undeclared source fields are dropped, never emitted."""
    gate = _gate("g1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    gate["brandNewField"] = {"nested": True}
    transport = _FakeTransport({"/console/v1/gates": [_envelope([gate])]})
    batches = list(_connector(transport).extract("gates", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(GATES_SPEC.schema, check_metadata=False)
    assert "brandNewField" not in batches[0].schema.names
    assert "permalink" not in batches[0].schema.names


@pytest.mark.parametrize(
    ("stream", "path", "source_key", "column"),
    [
        ("gates", "/console/v1/gates", "name", "name"),
        ("configs", "/console/v1/dynamic_configs", "defaultValue", "default_value"),
        ("audit_logs", "/console/v1/audit_logs", "date", "event_time"),
    ],
)
def test_5b_declared_column_missing_from_every_record_raises_with_zero_batches(
    stream: str, path: str, source_key: str, column: str
) -> None:
    """Case 5b — a declared column absent from every record of a page raises, never NULL-fills."""
    if stream == "gates":
        records: list[dict[str, Any]] = [_gate("g1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))]
    elif stream == "configs":
        records = [_config("c1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))]
    else:
        records = [_audit("e1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))]
    for record in records:
        del record[source_key]
    transport = _FakeTransport({path: [_envelope(records)]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract(stream, WINDOW))
    message = str(excinfo.value)
    assert f"'{stream}'" in message
    assert f"'{column}'" in message
    assert emitted == []


def test_5c_record_level_sparsity_is_not_schema_drift() -> None:
    full = _gate("g1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    sparse = _gate("g2", datetime(2026, 1, 1, 10, 45, tzinfo=UTC), lastModifierName="Grace")
    del sparse["lastModifierID"]
    transport = _FakeTransport({"/console/v1/gates": [_envelope([full, sparse])]})
    rows = _rows_of(_connector(transport).extract("gates", WINDOW))
    assert rows[0]["last_modifier_name"] is None
    assert rows[1]["last_modifier_name"] == "Grace"
    assert rows[1]["last_modifier_id"] is None


# --- contract acceptance --------------------------------------------------------


def test_populated_window_passes_contract_for_every_stream() -> None:
    transport = _FakeTransport(_populated_routes())
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"gates": 2, "configs": 1, "audit_logs": 2}
