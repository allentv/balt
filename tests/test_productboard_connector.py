"""Unit tests for the Productboard connector: AGENTS.md's five mandated cases.

Plus the design.md coverage: type-scoped entity requests, inclusive server
bounds with exact client-side half-open correction, cursor pagination via
``links.next``, canonical ``fields`` serialization, configuration precedence,
deterministic ordering, and the failure-translation wording.
"""

import json
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.productboard import (
    FEATURES_SPEC,
    ITEMS_SPEC,
    NOTES_SPEC,
    ProductboardAPIError,
    ProductboardConnector,
    ProductboardSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

BASE = "https://api.productboard.com/v2"
TOKEN = "sanitized-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

EMPTY_PAGE = json.dumps({"data": [], "links": {}})


def page(records: list[dict[str, Any]], next_url: str | None = None) -> str:
    """One documented ``{data, links}`` envelope."""
    links: dict[str, str] = {}
    if next_url is not None:
        links["next"] = next_url
    return json.dumps({"data": records, "links": links})


def make_entity(
    entity_id: str,
    updated_at: str | None,
    *,
    created_at: str | None = "2026-01-01T09:00:00Z",
    **overrides: Any,
) -> dict[str, Any]:
    """One sanitized Productboard entity payload; ``overrides`` inject extras."""
    entity: dict[str, Any] = {
        "id": entity_id,
        "type": "feature",
        "createdAt": created_at,
        "updatedAt": updated_at,
        "fields": {"name": f"Entity {entity_id}"},
        "relationships": {"parent": {"data": None}},  # undeclared: dropped
    }
    entity.update(overrides)
    return entity


def make_note(
    note_id: str,
    created_at: str | None,
    **overrides: Any,
) -> dict[str, Any]:
    """One sanitized Productboard note payload; ``overrides`` inject extras."""
    note: dict[str, Any] = {
        "id": note_id,
        "type": "textNote",
        "createdAt": created_at,
        "updatedAt": created_at,
        "fields": {"title": f"Note {note_id}"},
        "relationships": {"owner": {"data": None}},  # undeclared: dropped
    }
    note.update(overrides)
    return note


def features_url() -> str:
    query = urllib.parse.urlencode({"type[]": ["feature", "subfeature"]}, doseq=True)
    return f"{BASE}/entities?{query}"


def items_url() -> str:
    query = urllib.parse.urlencode({"type[]": ["product", "component"]}, doseq=True)
    return f"{BASE}/entities?{query}"


def notes_url(
    start: datetime = WINDOW.start,
    end: datetime = WINDOW.end,
) -> str:
    query = urllib.parse.urlencode(
        {"createdFrom": start.isoformat(), "createdTo": end.isoformat()}
    )
    return f"{BASE}/notes?{query}"


def _query(url: str) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlparse(url).query)


class FakeTransport:
    """Records every call and replays canned responses (empty page by default)."""

    def __init__(
        self,
        responses: dict[str, str | TransportResponse] | None = None,
        *,
        error: BaseException | None = None,
    ) -> None:
        self.responses: dict[str, str | TransportResponse] = (
            responses if responses is not None else {}
        )
        self.error = error
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self.error is not None:
            raise self.error
        response = self.responses.get(url, EMPTY_PAGE)
        if isinstance(response, TransportResponse):
            return response
        return TransportResponse(status=200, body=response)


def _connector(transport: FakeTransport) -> ProductboardConnector:
    return ProductboardConnector(api_token=TOKEN, transport=transport)


def _rows(
    connector: ProductboardConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


def populated_transport() -> FakeTransport:
    """One in-window record per stream, keyed by the exact request URLs."""
    feature_records = [
        make_entity("f-a", "2026-01-01T10:15:00Z"),
        make_entity("f-b", "2026-01-01T11:45:00Z"),
    ]
    item_records = [make_entity("p-a", "2026-01-01T10:30:00Z", type="product")]
    note_records = [make_note("n-a", "2026-01-01T10:45:00Z")]
    return FakeTransport(
        {
            features_url(): page(feature_records),
            items_url(): page(item_records),
            notes_url(): page(note_records),
        }
    )


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_PRODUCTBOARD_API_TOKEN", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_declare_three_fixed_specs() -> None:
    connector = ProductboardConnector()  # streams() needs no configuration
    assert connector.streams() == (FEATURES_SPEC, ITEMS_SPEC, NOTES_SPEC)
    assert {spec.name for spec in connector.streams()} == {"features", "items", "notes"}
    for spec in connector.streams():
        assert spec.schema.get_field_index("event_date") >= 0


def test_specs_declare_primary_key_and_partition() -> None:
    for spec in (FEATURES_SPEC, ITEMS_SPEC, NOTES_SPEC):
        assert spec.primary_key == ("id",)
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        for column in ("created_at", "updated_at"):
            field = spec.schema.field(column)
            assert isinstance(field.type, pa.TimestampType)
            assert field.type.tz == "UTC"


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    schema = pa.schema(
        [pa.field("id", pa.string()), pa.field("created_at", pa.timestamp("us"))]
    )
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=schema)


def test_stream_spec_rejects_unknown_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            partition_by=("event_date",),
        )


def test_settings_field_description_names_variable() -> None:
    description = ProductboardSettings.model_fields["api_token"].description
    assert description is not None
    assert "BALT_PRODUCTBOARD_API_TOKEN" in description


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PRODUCTBOARD_API_TOKEN", "env-token")
    assert ProductboardSettings().api_token == "env-token"


def test_env_token_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PRODUCTBOARD_API_TOKEN", "env-token")
    transport = FakeTransport()
    list(ProductboardConnector(transport=transport).extract("features", WINDOW))
    assert transport.calls[0][1]["Authorization"] == "Bearer env-token"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_PRODUCTBOARD_API_TOKEN", "env-token")
    transport = FakeTransport()
    list(ProductboardConnector(api_token="ctor-token", transport=transport).extract("features", WINDOW))
    assert transport.calls[0][1]["Authorization"] == "Bearer ctor-token"


def test_missing_config_names_environment_variable() -> None:
    transport = FakeTransport()
    with pytest.raises(ValueError, match="BALT_PRODUCTBOARD_API_TOKEN") as excinfo:
        list(ProductboardConnector(transport=transport).extract("features", WINDOW))
    assert "api_token" in str(excinfo.value)
    assert transport.calls == []  # raises before any request


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector(FakeTransport()).extract("nope", WINDOW)
    assert "'features'" in str(excinfo.value)
    assert "'notes'" in str(excinfo.value)


def test_request_headers_shape() -> None:
    transport = FakeTransport()
    _rows(_connector(transport), "features")
    url, headers = transport.calls[0]
    assert urllib.parse.urlparse(url).netloc == "api.productboard.com"
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert headers["Accept"] == "application/json"


# --- request construction (2.1, 2.2, 2.3) -----------------------------------


def test_features_request_scopes_entity_types() -> None:
    transport = FakeTransport({features_url(): page([make_entity("f-1", "2026-01-01T10:30:00Z")])})
    _rows(_connector(transport), "features")
    url = transport.calls[0][0]
    assert urllib.parse.urlparse(url).path == "/v2/entities"
    query = _query(url)
    assert query["type[]"] == ["feature", "subfeature"]
    assert "limit" not in query  # not a documented v2 parameter — never sent


def test_items_request_scopes_entity_types() -> None:
    transport = FakeTransport({items_url(): page([make_entity("p-1", "2026-01-01T10:30:00Z")])})
    _rows(_connector(transport), "items")
    url = transport.calls[0][0]
    assert urllib.parse.urlparse(url).path == "/v2/entities"
    assert _query(url)["type[]"] == ["product", "component"]


def test_notes_request_carries_only_window_derived_bounds() -> None:
    transport = FakeTransport()
    _rows(_connector(transport), "notes")
    url = transport.calls[0][0]
    assert urllib.parse.urlparse(url).path == "/v2/notes"
    query = _query(url)
    assert set(query) == {"createdFrom", "createdTo"}
    assert query["createdFrom"] == [WINDOW.start.isoformat()]
    assert query["createdTo"] == [WINDOW.end.isoformat()]


# --- window semantics (2.2, 2.3) --------------------------------------------


def test_half_open_window_filters_both_edges() -> None:
    records = [
        make_entity("e-0959", "2026-01-01T09:59:00Z"),
        make_entity("e-1000", "2026-01-01T10:00:00Z"),
        make_entity("e-1159", "2026-01-01T11:59:00Z"),
        make_entity("e-1200", "2026-01-01T12:00:00Z"),
    ]
    transport = FakeTransport({features_url(): page(records)})
    rows = _rows(_connector(transport), "features")
    assert [row["id"] for row in rows] == ["e-1000", "e-1159"]


def test_inclusive_server_bounds_corrected_client_side() -> None:
    records = [
        make_note("n-0959", "2026-01-01T09:59:59Z"),
        make_note("n-1000", "2026-01-01T10:00:00Z"),
        make_note("n-1159", "2026-01-01T11:59:59Z"),
        make_note("n-1200", "2026-01-01T12:00:00Z"),  # inclusive createdTo may return it
    ]
    transport = FakeTransport({notes_url(): page(records)})
    rows = _rows(_connector(transport), "notes")
    query = _query(transport.calls[0][0])
    assert query["createdTo"] == [WINDOW.end.isoformat()]  # inclusive server bound sent
    assert [row["id"] for row in rows] == ["n-1000", "n-1159"]  # half-open correction wins


def test_historical_window_is_independent_of_now() -> None:
    records = [
        make_entity("e-old", "2020-06-15T08:00:00Z"),
        make_entity("e-new", "2026-01-01T10:30:00Z"),
    ]
    transport = FakeTransport({features_url(): page(records)})
    historical = ExtractWindow(
        start=datetime(2020, 6, 15, tzinfo=UTC),
        end=datetime(2020, 6, 16, tzinfo=UTC),
    )
    rows = _rows(_connector(transport), "features", historical)
    assert [row["id"] for row in rows] == ["e-old"]


def test_null_or_unparsable_window_time_excludes_record() -> None:
    records = [
        make_entity("e-null", None),
        make_entity("e-bad", "not-a-timestamp"),
        make_entity("e-ok", "2026-01-01T10:30:00Z"),
    ]
    transport = FakeTransport({features_url(): page(records)})
    rows = _rows(_connector(transport), "features")
    assert [row["id"] for row in rows] == ["e-ok"]


def test_null_or_unparsable_created_at_excludes_note() -> None:
    records = [
        make_note("n-null", None),
        make_note("n-bad", "not-a-timestamp"),
        make_note("n-ok", "2026-01-01T10:30:00Z"),
    ]
    transport = FakeTransport({notes_url(): page(records)})
    rows = _rows(_connector(transport), "notes")
    assert [row["id"] for row in rows] == ["n-ok"]


# --- pagination (2.2, 2.3) ---------------------------------------------------


def test_cursor_pagination_follows_links_next_verbatim() -> None:
    first_url = features_url()
    next_url = first_url + "&pageCursor=abc123"
    transport = FakeTransport(
        {
            first_url: page([make_entity("f-1", "2026-01-01T10:10:00Z")], next_url=next_url),
            next_url: page([make_entity("f-2", "2026-01-01T10:20:00Z")]),
        }
    )
    rows = _rows(_connector(transport), "features")
    assert [call[0] for call in transport.calls] == [first_url, next_url]
    assert [row["id"] for row in rows] == ["f-1", "f-2"]
    assert _query(next_url)["pageCursor"] == ["abc123"]


def test_pagination_stops_without_next_link() -> None:
    transport = FakeTransport({features_url(): page([make_entity("f-1", "2026-01-01T10:30:00Z")])})
    rows = _rows(_connector(transport), "features")
    assert [row["id"] for row in rows] == ["f-1"]
    assert len(transport.calls) == 1  # no next link -> no further pages


def test_multi_page_notes_reassembled_in_ascending_order() -> None:
    first_url = notes_url()
    next_url = first_url + "&pageCursor=xyz789"
    transport = FakeTransport(
        {
            first_url: page(
                [
                    make_note("n-1159", "2026-01-01T11:59:00Z"),
                    make_note("n-1100", "2026-01-01T11:00:00Z"),
                ],
                next_url=next_url,
            ),
            next_url: page(
                [
                    make_note("n-1030", "2026-01-01T10:30:00Z"),
                    make_note("n-1000", "2026-01-01T10:00:00Z"),
                ]
            ),
        }
    )
    rows = _rows(_connector(transport), "notes")
    assert [row["id"] for row in rows] == ["n-1000", "n-1030", "n-1100", "n-1159"]


def test_note_time_ties_break_on_id() -> None:
    records = [
        make_note("n-z", "2026-01-01T10:30:00Z"),
        make_note("n-a", "2026-01-01T10:30:00Z"),
    ]
    transport = FakeTransport({notes_url(): page(records)})
    rows = _rows(_connector(transport), "notes")
    assert [row["id"] for row in rows] == ["n-a", "n-z"]


def test_features_rows_sorted_by_id() -> None:
    records = [make_entity("f-2", "2026-01-01T10:20:00Z"), make_entity("f-1", "2026-01-01T10:10:00Z")]
    transport = FakeTransport({features_url(): page(records)})
    rows = _rows(_connector(transport), "features")
    assert [row["id"] for row in rows] == ["f-1", "f-2"]


# --- projection and determinism (2.2, 2.3) ----------------------------------


def test_configured_fields_never_widen_schema() -> None:
    entity = make_entity("f-1", "2026-01-01T10:30:00Z")
    entity["brandNewTopLevel"] = {"x": 1}  # undeclared top-level source field
    entity["fields"] = {"zeta": 1, "alpha": {"k": [1, 2]}}
    transport = FakeTransport({features_url(): page([entity])})
    row = _rows(_connector(transport), "features")[0]
    assert set(row) == set(FEATURES_SPEC.schema.names)
    assert "brandNewTopLevel" not in row
    assert row["fields"] == '{"alpha":{"k":[1,2]},"zeta":1}'  # canonical: sorted, compact


def test_absent_fields_object_emits_null() -> None:
    entity = make_entity("f-1", "2026-01-01T10:30:00Z", fields=None)
    transport = FakeTransport({features_url(): page([entity])})
    row = _rows(_connector(transport), "features")[0]
    assert row["fields"] is None


def test_redacted_pii_values_pass_through_unchanged() -> None:
    note = make_note("n-1", "2026-01-01T10:30:00Z", fields={"ownerEmail": "[redacted]"})
    transport = FakeTransport({notes_url(): page([note])})
    row = _rows(_connector(transport), "notes")[0]
    assert row["fields"] == '{"ownerEmail":"[redacted]"}'


def test_event_date_derived_from_window_time() -> None:
    feature = make_entity("f-1", "2026-01-01T10:30:00Z", created_at="2025-12-31T23:59:00Z")
    note = make_note("n-1", "2026-01-01T10:30:00Z", updatedAt="2026-01-02T00:00:00Z")
    transport = FakeTransport({features_url(): page([feature]), notes_url(): page([note])})
    connector = _connector(transport)
    feature_row = _rows(connector, "features")[0]
    assert feature_row["event_date"] == date(2026, 1, 1)
    assert feature_row["event_date"] == feature_row["updated_at"].date()
    note_row = _rows(connector, "notes")[0]
    assert note_row["event_date"] == date(2026, 1, 1)
    assert note_row["event_date"] == note_row["created_at"].date()


def test_batches_cap_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    records = [make_entity(f"f-{i}", "2026-01-01T10:30:00Z") for i in range(5)]
    transport = FakeTransport({features_url(): page(records)})
    monkeypatch.setattr("balt.connectors.productboard.connector._BATCH_ROWS", 2)
    batches = list(_connector(transport).extract("features", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(FEATURES_SPEC.schema, check_metadata=False)


# --- failure translation (2.1, 2.3) -----------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_names_status_token_and_scope(code: int) -> None:
    transport = FakeTransport(
        {features_url(): TransportResponse(status=code, body='{"error": {"code": "unauthorized"}}')}
    )
    with pytest.raises(ProductboardAPIError, match=f"status {code}") as excinfo:
        list(_connector(transport).extract("features", WINDOW))
    message = str(excinfo.value)
    assert "BALT_PRODUCTBOARD_API_TOKEN" in message
    assert "entities:read/notes:read" in message


def test_rate_limited_response_is_actionable_and_not_retried() -> None:
    transport = FakeTransport(
        {features_url(): TransportResponse(status=429, body='{"error": {"code": "rate_limit"}}')}
    )
    with pytest.raises(ProductboardAPIError, match="status 429"):
        list(_connector(transport).extract("features", WINDOW))
    assert len(transport.calls) == 1  # no in-process retry


def test_client_error_surfaces_api_message() -> None:
    transport = FakeTransport(
        {
            notes_url(): TransportResponse(
                status=400,
                body='{"error": {"code": "request.invalid", "message": "createdFrom must be before createdTo"}}',
            )
        }
    )
    with pytest.raises(ProductboardAPIError, match="status 400") as excinfo:
        list(_connector(transport).extract("notes", WINDOW))
    assert "request.invalid" in str(excinfo.value)


def test_unreachable_host_preserves_original_failure() -> None:
    transport = FakeTransport(error=urllib.error.URLError(ConnectionRefusedError("refused")))
    with pytest.raises(ConnectionError, match="Productboard request") as excinfo:
        list(_connector(transport).extract("features", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_malformed_json_raises_value_error_naming_endpoint() -> None:
    transport = FakeTransport({features_url(): "<html>not json</html>"})
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        list(_connector(transport).extract("features", WINDOW))
    assert "entities" in str(excinfo.value)


def test_wrong_shape_body_raises_value_error_naming_endpoint() -> None:
    transport = FakeTransport({features_url(): '{"error": "ok"}'})
    with pytest.raises(ValueError, match="envelope") as excinfo:
        list(_connector(transport).extract("features", WINDOW))
    assert "entities" in str(excinfo.value)


# --- schema drift (2.2, 2.3) ------------------------------------------------


def test_5_extra_source_field_leaves_stream_unchanged() -> None:
    """Case 5a — a source field added after the spec leaves the stream unchanged."""
    entity = make_entity("f-1", "2026-01-01T10:30:00Z")
    entity["workflowStage"] = "review"  # undeclared: dropped by projection
    transport = FakeTransport({features_url(): page([entity])})
    rows = _rows(_connector(transport), "features")
    assert set(rows[0]) == set(FEATURES_SPEC.schema.names)
    assert "workflowStage" not in rows[0]


def test_5_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column missing from every record raises, never NULL-fills."""
    entity = make_entity("f-1", "2026-01-01T10:30:00Z")
    del entity["updatedAt"]
    transport = FakeTransport({features_url(): page([entity])})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared column 'updated_at'") as excinfo:
        emitted = list(_connector(transport).extract("features", WINDOW))
    assert "stream 'features'" in str(excinfo.value)
    assert emitted == []


def test_partial_column_absence_emits_null_for_that_row() -> None:
    complete = make_entity("f-1", "2026-01-01T10:30:00Z")
    incomplete = make_entity("f-2", "2026-01-01T10:40:00Z")
    del incomplete["type"]  # absent from one record only -> NULL, not a drift error
    transport = FakeTransport({features_url(): page([complete, incomplete])})
    rows = {row["id"]: row for row in _rows(_connector(transport), "features")}
    assert rows["f-1"]["type"] == "feature"
    assert rows["f-2"]["type"] is None


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema, for all three streams."""
    connector = _connector(populated_transport())
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"features": 2, "items": 1, "notes": 1}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(FakeTransport())
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"features": 0, "items": 0, "notes": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(populated_transport())
    for name in ("features", "items", "notes"):
        first = list(connector.extract(name, WINDOW))
        second = list(connector.extract(name, WINDOW))
        assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


@pytest.mark.parametrize(
    "scenario", ["missing_config", "unauthorized", "rate_limited", "malformed_body"]
)
def test_4_error_handling_emits_zero_batches(scenario: str) -> None:
    """Case 4 — config, HTTP, and payload failures raise before any batch."""
    if scenario == "missing_config":
        connector = ProductboardConnector(transport=FakeTransport())
        expected: type[Exception] = ValueError
        needle = "BALT_PRODUCTBOARD_API_TOKEN"
    elif scenario == "unauthorized":
        connector = _connector(
            FakeTransport(
                {features_url(): TransportResponse(status=401, body='{"error": "nope"}')}
            )
        )
        expected = ProductboardAPIError
        needle = "status 401"
    elif scenario == "rate_limited":
        connector = _connector(
            FakeTransport(
                {features_url(): TransportResponse(status=429, body='{"error": "slow down"}')}
            )
        )
        expected = ProductboardAPIError
        needle = "status 429"
    else:
        connector = _connector(FakeTransport({features_url(): "<html>oops</html>"}))
        expected = ValueError
        needle = "not valid JSON"
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(expected, match=needle):
        emitted = list(connector.extract("features", WINDOW))
    assert emitted == []
