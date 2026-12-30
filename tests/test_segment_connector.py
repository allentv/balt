"""Unit tests for the Segment connector: AGENTS.md's five mandated cases.

HTTP is reached only through the injectable transport seam, so every response
is a sanitized inline fixture and no network is involved. Covers the five
mandated cases (populated window, empty window, idempotent rerun, error
handling, schema drift) plus config precedence, header/request construction,
required-count cursor pagination, window boundary filtering, rules-stream
binding, and batching.
"""

import json
import urllib.error
import urllib.parse
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.segment import (
    TRACKING_PLAN_RULES_SCHEMA,
    TRACKING_PLANS_SCHEMA,
    TRACKING_PLANS_SPEC,
    SegmentAPIError,
    SegmentConnector,
    SegmentSettings,
    TransportResponse,
    rules_stream_spec,
)
from balt.contracts import ExtractWindow, StreamSpec, as_batch_reader
from balt.testing import assert_connector_contract

API_TOKEN = "sanitized-access-token"
ENV_TOKEN = "env-access-token"
PLAN_ID = "tp_2f0e5370-0000-4000-8000-000000000001"
BINDINGS = {"feedback_rules": PLAN_ID}

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


def make_plan(plan_id: str, updated_at: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Tracking Plan payload as the API returns it."""
    plan: dict[str, Any] = {
        "id": plan_id,
        "name": f"Plan {plan_id}",
        "slug": f"plan-{plan_id}",
        "description": "sanitized plan",
        "type": "LIVE",
        "createdAt": "2026-01-01T09:00:00.000Z",
        "updatedAt": updated_at,
    }
    plan.update(overrides)
    return plan


def make_rule(
    rule_type: str, key: str, updated_at: str, **overrides: Any
) -> dict[str, Any]:
    """One sanitized Tracking Plan rule payload as the API returns it."""
    rule: dict[str, Any] = {
        "type": rule_type,
        "key": key,
        "version": 1,
        "jsonSchema": {"type": "object", "properties": {"userId": {"type": "string"}}},
        "createdAt": "2026-01-01T09:00:00.000Z",
        "updatedAt": updated_at,
        "deprecatedAt": None,
    }
    rule.update(overrides)
    return rule


def envelope(items_key: str, records: list[dict[str, Any]], next_cursor: str | None = None) -> str:
    """One documented ``{data, pagination}`` response body."""
    pagination: dict[str, Any] = {"current": "MA=="}
    if next_cursor is not None:
        pagination["next"] = next_cursor
    return json.dumps({"data": {items_key: records, "pagination": pagination}})


#: Two in-window plans and two in-window rules for the contract cases.
POPULATED_PLANS = [
    make_plan("p-1", "2026-01-01T10:30:00.000Z"),
    make_plan("p-2", "2026-01-01T11:00:00.000Z"),
]
POPULATED_RULES = [
    make_rule("TRACK", "order completed", "2026-01-01T10:15:00.000Z"),
    make_rule("PAGE", "home viewed", "2026-01-01T11:45:00.000Z"),
]


class _FakeTransport:
    """Records every call; replays canned pages (empty page once exhausted)."""

    def __init__(
        self,
        *,
        plans: list[dict[str, Any]] | None = None,
        rules: list[dict[str, Any]] | None = None,
        plans_pages: list[str] | None = None,
        rules_pages: list[str] | None = None,
        status: int = 200,
        raw: str | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._plans_pages = (
            list(plans_pages) if plans_pages is not None else [envelope("trackingPlans", plans or [])]
        )
        self._rules_pages = (
            list(rules_pages) if rules_pages is not None else [envelope("rules", rules or [])]
        )
        self._status = status
        self._raw = raw
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._raw is not None:
            return TransportResponse(status=self._status, body=self._raw)
        path = urllib.parse.urlparse(url).path
        if path == "/tracking-plans":
            queue = self._plans_pages
            empty = envelope("trackingPlans", [])
        elif path.endswith("/rules"):
            queue = self._rules_pages
            empty = envelope("rules", [])
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        return TransportResponse(status=200, body=queue.pop(0) if queue else empty)


def _connector(
    transport: _FakeTransport | None = None,
    *,
    plans: Mapping[str, str] | None = None,
    access_token: str | None = API_TOKEN,
) -> SegmentConnector:
    return SegmentConnector(
        access_token=access_token,
        plans=BINDINGS if plans is None else plans,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _query(url: str) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlparse(url).query)


@pytest.fixture(autouse=True)
def _no_env_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_SEGMENT_ACCESS_TOKEN", raising=False)


# --- configuration and stream declarations (1.1, 1.2, 2.1) -----------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SEGMENT_ACCESS_TOKEN", ENV_TOKEN)
    settings = SegmentSettings()  # no connector arguments involved
    assert settings.access_token == ENV_TOKEN
    description = SegmentSettings.model_fields["access_token"].description or ""
    assert "BALT_SEGMENT_ACCESS_TOKEN" in description


def test_env_token_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SEGMENT_ACCESS_TOKEN", ENV_TOKEN)
    transport = _FakeTransport(plans=POPULATED_PLANS)
    connector = SegmentConnector(plans=BINDINGS, transport=transport)
    _rows_of(connector.extract("tracking_plans", WINDOW))
    assert transport.calls[0][1]["Authorization"] == f"Bearer {ENV_TOKEN}"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SEGMENT_ACCESS_TOKEN", ENV_TOKEN)
    transport = _FakeTransport(plans=POPULATED_PLANS)
    _connector(transport, access_token="ctor-token").extract("tracking_plans", WINDOW)
    assert transport.calls[0][1]["Authorization"] == "Bearer ctor-token"


def test_missing_token_names_environment_variable() -> None:
    connector = _connector(access_token=None)
    with pytest.raises(ValueError, match="BALT_SEGMENT_ACCESS_TOKEN"):
        connector.extract("tracking_plans", WINDOW)


def test_streams_returns_tracking_plans_plus_one_rules_spec_per_binding() -> None:
    connector = _connector(plans=BINDINGS)
    assert [spec.name for spec in connector.streams()] == ["tracking_plans", "feedback_rules"]
    plans_spec, rules_spec = connector.streams()
    assert plans_spec.schema.equals(TRACKING_PLANS_SCHEMA)
    assert rules_spec.schema.equals(TRACKING_PLAN_RULES_SCHEMA)
    assert rules_spec.schema.equals(rules_stream_spec("feedback_rules").schema)


def test_no_bindings_yields_only_tracking_plans() -> None:
    assert [spec.name for spec in _connector(plans={}).streams()] == ["tracking_plans"]


def test_reserved_stream_name_is_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="tracking_plans"):
        _connector(plans={"tracking_plans": PLAN_ID})


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(plans=BINDINGS).extract("nope", WINDOW)
    assert "tracking_plans" in str(excinfo.value)
    assert "feedback_rules" in str(excinfo.value)


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("created_at", pa.timestamp("us"))]),
        )


def test_stream_spec_rejects_partition_column_outside_schema() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_specs_declare_key_and_partition_rules() -> None:
    assert TRACKING_PLANS_SPEC.primary_key == ("id",)
    assert TRACKING_PLANS_SPEC.partition_by == ("event_date",)
    rules_spec = rules_stream_spec("feedback_rules")
    assert rules_spec.primary_key == ()
    assert rules_spec.partition_by == ("event_date",)
    assert rules_spec.write_mode == "overwrite_partition"


# --- request construction (2.1) --------------------------------------------


def test_request_carries_auth_accept_endpoint_and_count() -> None:
    transport = _FakeTransport(plans=POPULATED_PLANS)
    _rows_of(_connector(transport).extract("tracking_plans", WINDOW))
    url, headers = transport.calls[0]
    parsed = urllib.parse.urlparse(url)
    assert (parsed.netloc, parsed.path) == ("api.segmentapis.com", "/tracking-plans")
    assert headers["Authorization"] == f"Bearer {API_TOKEN}"
    assert headers["Accept"] == "application/json"
    assert _query(url)["pagination.count"] == ["1000"]


# --- pagination: required count, opaque cursor (2.2) ------------------------


def test_count_present_on_first_and_later_requests() -> None:
    transport = _FakeTransport(
        plans_pages=[
            envelope("trackingPlans", [make_plan("p-1", "2026-01-01T10:30:00.000Z")], "c1"),
            envelope("trackingPlans", [make_plan("p-2", "2026-01-01T11:00:00.000Z")]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-1", "p-2"]
    assert len(transport.calls) == 2
    assert _query(transport.calls[0][0])["pagination.count"] == ["1000"]
    assert "pagination.cursor" not in _query(transport.calls[0][0])
    assert _query(transport.calls[1][0])["pagination.count"] == ["1000"]


def test_cursor_is_passed_back_verbatim() -> None:
    cursor = "Y3Vyc29y+LWRhdGE=/opaque=="
    transport = _FakeTransport(
        plans_pages=[
            envelope("trackingPlans", [make_plan("p-1", "2026-01-01T10:30:00.000Z")], cursor),
            envelope("trackingPlans", [make_plan("p-2", "2026-01-01T11:00:00.000Z")]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-1", "p-2"]  # records beyond page one
    assert _query(transport.calls[1][0])["pagination.cursor"] == [cursor]


def test_pagination_stops_when_next_cursor_is_absent() -> None:
    transport = _FakeTransport(plans=[make_plan("p-1", "2026-01-01T10:30:00.000Z")])
    rows = _rows_of(_connector(transport).extract("tracking_plans", WINDOW))
    assert len(rows) == 1
    assert len(transport.calls) == 1


def test_pagination_stops_on_empty_page() -> None:
    transport = _FakeTransport(
        plans_pages=[
            envelope("trackingPlans", [make_plan("p-1", "2026-01-01T10:30:00.000Z")], "c1"),
            envelope("trackingPlans", []),
        ]
    )
    rows = _rows_of(_connector(transport).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-1"]
    assert len(transport.calls) == 2


# --- window semantics (2.2) ------------------------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    plans = [
        make_plan("p-0959", "2026-01-01T09:59:00.000Z"),
        make_plan("p-1000", "2026-01-01T10:00:00.000Z"),
        make_plan("p-1159", "2026-01-01T11:59:00.000Z"),
        make_plan("p-1200", "2026-01-01T12:00:00.000Z"),
    ]
    rows = _rows_of(_connector(_FakeTransport(plans=plans)).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-1000", "p-1159"]


def test_unparsable_or_missing_updated_at_excludes_record() -> None:
    without_key = make_plan("p-nokey", "2026-01-01T10:30:00.000Z")
    del without_key["updatedAt"]
    plans = [
        make_plan("p-bad", "not-a-timestamp"),
        without_key,
        make_plan("p-ok", "2026-01-01T10:30:00.000Z"),
    ]
    rows = _rows_of(_connector(_FakeTransport(plans=plans)).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-ok"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 2, tzinfo=UTC),
    )
    plans = [make_plan("old-1", "2025-06-01T12:00:00.000Z")]
    connector = _connector(_FakeTransport(plans=plans))
    rows = _rows_of(connector.extract("tracking_plans", historical))
    assert [row["id"] for row in rows] == ["old-1"]


def test_rows_sorted_by_id() -> None:
    plans = [
        make_plan("p-c", "2026-01-01T10:30:00.000Z"),
        make_plan("p-a", "2026-01-01T10:31:00.000Z"),
        make_plan("p-b", "2026-01-01T10:32:00.000Z"),
    ]
    rows = _rows_of(_connector(_FakeTransport(plans=plans)).extract("tracking_plans", WINDOW))
    assert [row["id"] for row in rows] == ["p-a", "p-b", "p-c"]


def test_event_date_derived_from_updated_at() -> None:
    rows = _rows_of(
        _connector(_FakeTransport(plans=POPULATED_PLANS)).extract("tracking_plans", WINDOW)
    )
    for row in rows:
        assert row["event_date"] == row["updated_at"].date() == date(2026, 1, 1)


def test_rows_accumulate_into_batches_of_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.segment.connector._BATCH_ROWS", 2)
    plans = [make_plan(f"p-{i}", "2026-01-01T10:30:00.000Z") for i in range(5)]
    connector = _connector(_FakeTransport(plans=plans))
    batches = list(connector.extract("tracking_plans", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert pa.Table.from_batches(batches).num_rows == 5


# --- rules streams: binding, projection, ordering (2.3) ---------------------


def test_rules_url_is_built_from_the_binding() -> None:
    transport = _FakeTransport(rules=POPULATED_RULES)
    _rows_of(_connector(transport).extract("feedback_rules", WINDOW))
    path = urllib.parse.urlparse(transport.calls[0][0]).path
    assert path == f"/tracking-plans/{PLAN_ID}/rules"


def test_rules_carry_plan_id_from_the_binding() -> None:
    rows = _rows_of(
        _connector(_FakeTransport(rules=POPULATED_RULES)).extract("feedback_rules", WINDOW)
    )
    assert rows
    assert all(row["plan_id"] == PLAN_ID for row in rows)


def test_boundary_rules_are_kept_and_dropped() -> None:
    rules = [
        make_rule("TRACK", "a", "2026-01-01T09:59:00.000Z"),
        make_rule("TRACK", "b", "2026-01-01T10:00:00.000Z"),
        make_rule("TRACK", "c", "2026-01-01T11:59:00.000Z"),
        make_rule("TRACK", "d", "2026-01-01T12:00:00.000Z"),
    ]
    rows = _rows_of(_connector(_FakeTransport(rules=rules)).extract("feedback_rules", WINDOW))
    assert [row["key"] for row in rows] == ["b", "c"]


def test_json_schema_is_canonical_json() -> None:
    first = {"type": "object", "properties": {"b": {"type": "number"}, "a": {"type": "string"}}}
    second = {"properties": {"a": {"type": "string"}, "b": {"type": "number"}}, "type": "object"}
    run1 = _rows_of(
        _connector(
            _FakeTransport(rules=[make_rule("TRACK", "k", "2026-01-01T10:30:00.000Z", jsonSchema=first)])
        ).extract("feedback_rules", WINDOW)
    )
    run2 = _rows_of(
        _connector(
            _FakeTransport(
                rules=[make_rule("TRACK", "k", "2026-01-01T10:30:00.000Z", jsonSchema=second)]
            )
        ).extract("feedback_rules", WINDOW)
    )
    expected = '{"properties":{"a":{"type":"string"},"b":{"type":"number"}},"type":"object"}'
    assert run1[0]["json_schema"] == expected
    assert run2[0]["json_schema"] == expected


def test_rules_sorted_by_type_key_created_at() -> None:
    rules = [
        make_rule("TRACK", "b", "2026-01-01T10:30:00.000Z", createdAt="2026-01-01T08:00:00.000Z"),
        make_rule("TRACK", "b", "2026-01-01T10:31:00.000Z", createdAt="2026-01-01T07:00:00.000Z"),
        make_rule("PAGE", "a", "2026-01-01T10:32:00.000Z"),
    ]
    rows = _rows_of(_connector(_FakeTransport(rules=rules)).extract("feedback_rules", WINDOW))
    assert [(row["type"], row["key"]) for row in rows] == [
        ("PAGE", "a"),
        ("TRACK", "b"),
        ("TRACK", "b"),
    ]
    assert [row["created_at"] for row in rows[1:]] == [
        datetime(2026, 1, 1, 7, tzinfo=UTC),
        datetime(2026, 1, 1, 8, tzinfo=UTC),
    ]


def test_zero_matching_rules_yields_zero_batches_with_declared_schema() -> None:
    connector = _connector(_FakeTransport(rules=[]))
    spec = rules_stream_spec("feedback_rules")
    batches = list(connector.extract("feedback_rules", WINDOW))
    assert batches == []
    # a zero-row reader still carries the declared schema
    reader = as_batch_reader(spec, connector.extract("feedback_rules", WINDOW))
    try:
        assert reader.schema.equals(spec.schema, check_metadata=False)
        assert list(reader) == []
    finally:
        reader.close()


# --- error handling (2.1, case 4) -------------------------------------------


def test_401_raises_with_status_message_and_causes() -> None:
    transport = _FakeTransport(
        status=401, raw=json.dumps({"errors": [{"status": 401, "message": "unauthenticated"}]})
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SegmentAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("tracking_plans", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "unauthenticated" in message
    assert "BALT_SEGMENT_ACCESS_TOKEN" in message
    assert "Tracking Plan read-only" in message
    assert "Protocols" in message
    assert emitted == []


def test_429_raises_with_message_and_no_retry() -> None:
    transport = _FakeTransport(
        status=429, raw=json.dumps({"errors": [{"status": 429, "message": "too many requests"}]})
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SegmentAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("tracking_plans", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "too many requests" in message
    assert len(transport.calls) == 1  # no in-process retry
    assert emitted == []


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "tracking-plans"),
        (json.dumps({"message": "ok"}), "tracking-plans"),
        (json.dumps([1, 2, 3]), "tracking-plans"),
    ],
)
def test_malformed_body_raises_value_error_naming_endpoint(body: str, needle: str) -> None:
    transport = _FakeTransport(raw=body)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(transport).extract("tracking_plans", WINDOW))
    assert "https://api.segmentapis.com" in str(excinfo.value)
    assert emitted == []


def test_connection_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("connection refused"))
    with pytest.raises(ConnectionError) as excinfo:
        _connector(transport).extract("tracking_plans", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
    assert "api.segmentapis.com" in str(excinfo.value)


def test_missing_config_raises_with_zero_batches() -> None:
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_SEGMENT_ACCESS_TOKEN"):
        emitted.extend(_connector(access_token=None).extract("tracking_plans", WINDOW))
    assert emitted == []


# --- schema drift (case 5) --------------------------------------------------


def test_extra_source_field_leaves_stream_unchanged() -> None:
    plan = make_plan("p-1", "2026-01-01T10:30:00.000Z", workspaceId="w_1")
    rows = _rows_of(
        _connector(_FakeTransport(plans=[plan])).extract("tracking_plans", WINDOW)
    )
    assert len(rows) == 1
    assert set(rows[0]) == set(TRACKING_PLANS_SCHEMA.names)
    assert "workspaceId" not in rows[0]


def test_declared_column_missing_from_every_record_raises_zero_batches() -> None:
    plans = [make_plan("p-1", "2026-01-01T10:30:00.000Z")]
    del plans[0]["slug"]
    transport = _FakeTransport(plans=plans)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("tracking_plans", WINDOW))
    message = str(excinfo.value)
    assert "slug" in message
    assert "tracking_plans" in message
    assert emitted == []


def test_rules_declared_column_missing_from_every_record_raises_zero_batches() -> None:
    rules = [make_rule("TRACK", "k", "2026-01-01T10:30:00.000Z")]
    del rules[0]["jsonSchema"]
    transport = _FakeTransport(rules=rules)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="json_schema") as excinfo:
        emitted.extend(_connector(transport).extract("feedback_rules", WINDOW))
    assert "feedback_rules" in str(excinfo.value)
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for both stream kinds."""
    connector = _connector(_FakeTransport(plans=POPULATED_PLANS, rules=POPULATED_RULES))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"tracking_plans": 2, "feedback_rules": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty pages
    assert list(connector.extract("tracking_plans", WINDOW)) == []
    assert list(connector.extract("feedback_rules", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"tracking_plans": 0, "feedback_rules": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    first = list(
        _connector(_FakeTransport(plans=POPULATED_PLANS, rules=POPULATED_RULES)).extract(
            "tracking_plans", WINDOW
        )
    )
    second = list(
        _connector(_FakeTransport(plans=POPULATED_PLANS, rules=POPULATED_RULES)).extract(
            "tracking_plans", WINDOW
        )
    )
    assert first
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


def test_4_error_handling_raises_with_zero_batches() -> None:
    """Case 4 — a failed page emits zero batches (see the error tests above)."""
    transport = _FakeTransport(
        status=500, raw=json.dumps({"errors": [{"status": 500, "message": "upstream exploded"}]})
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SegmentAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("tracking_plans", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "upstream exploded" in message
    assert emitted == []


def test_5_schema_drift_directions() -> None:
    """Case 5 — added source field dropped; missing declared field raises (see above)."""
    plan = make_plan("p-1", "2026-01-01T10:30:00.000Z", brandNewField="ignored")
    rows = _rows_of(
        _connector(_FakeTransport(plans=[plan])).extract("tracking_plans", WINDOW)
    )
    assert len(rows) == 1
    assert set(rows[0]) == set(TRACKING_PLANS_SCHEMA.names)
