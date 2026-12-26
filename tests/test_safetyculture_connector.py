"""Unit tests for the SafetyCulture (Mitti) connector: checklist cases + drift and error scenarios.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials. Timestamp
strings are built at runtime from ``datetime`` values (``_rfc3339``), so
every fixture and expectation derives from tz-aware UTC wall-clock times.
"""

import json
import urllib.error
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import date, datetime, timezone
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow
from balt.connectors.safetyculture import (
    INSPECTIONS_SPEC,
    SafetyCultureApiError,
    SafetyCultureConnector,
    SafetyCultureSettings,
)
from balt.connectors.safetyculture.connector import Transport, TransportResponse
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "sc-sanitized-test-token"
DEFAULT_BASE_URL = "https://api.mitti.com"

WINDOW = ExtractWindow(
    start=datetime(2023, 11, 14, 22, 0, tzinfo=UTC),
    end=datetime(2023, 11, 14, 23, 0, tzinfo=UTC),
    partition_column="event_date",
)

_BEFORE = datetime(2023, 11, 14, 21, 59, 59, tzinfo=UTC)
_START = WINDOW.start
_MICRO = datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=UTC)
_LATER = datetime(2023, 11, 14, 22, 30, tzinfo=UTC)
_END = WINDOW.end
_AFTER = datetime(2023, 11, 14, 23, 0, 1, tzinfo=UTC)


def _rfc3339(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _inspection(modified: datetime, **fields: Any) -> dict[str, Any]:
    """One sanitized feed row; ``fields`` override or extend the declared sources."""
    row: dict[str, Any] = {
        "id": "audit-0001",
        "name": "Daily site walk",
        "archived": False,
        "owner_id": "user-owner",
        "owner_name": "Pat Owner",
        "author_id": "user-author",
        "author_name": "Sam Author",
        "template_id": "template-001",
        "template_name": "Safety walk",
        "score": 87.5,
        "max_score": 100.0,
        "score_percentage": 87.5,
        "duration": 540,
        "created_at": "2023-11-14T21:00:00.000Z",
        "modified_at": _rfc3339(modified),
        "date_completed": None,
        "conducted_on": None,
        "location": "Site 1",
    }
    row.update(fields)
    return row


# Feed order as returned (newest first, boundary inclusivity unknown): rows at
# both window boundaries, past them, and one microsecond-precision timestamp.
_INSPECTIONS = [
    _inspection(_AFTER, id="audit-after", name="after end"),
    _inspection(_END, id="audit-end", name="at end"),
    _inspection(_LATER, id="audit-later", name="later"),
    _inspection(_MICRO, id="audit-micro", name="microsecond precision"),
    _inspection(_START, id="audit-start", name="at start"),
    _inspection(_BEFORE, id="audit-before", name="before start"),
]
_KEPT_IDS = ["audit-start", "audit-micro", "audit-later"]


@pytest.fixture(autouse=True)
def _no_safetyculture_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_SAFETYCULTURE_API_TOKEN", raising=False)
    monkeypatch.delenv("BALT_SAFETYCULTURE_BASE_URL", raising=False)


def _page(
    inspections: list[dict[str, Any]], next_page: str | None = None
) -> TransportResponse:
    payload = {
        "metadata": {"next_page": next_page, "remaining_records": 0},
        "data": inspections,
    }
    return TransportResponse(status=200, body=json.dumps(payload))


class _FakeTransport:
    """Canned-page transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], TransportResponse]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _feed(inspections: list[dict[str, Any]]) -> _FakeTransport:
    """A transport serving one canned page (``next_page: null``) for every request."""
    return _FakeTransport(lambda url, headers: _page(inspections))


def _paged(*pages: TransportResponse) -> _FakeTransport:
    """A transport serving the given pages in order, one per request."""
    queue = list(pages)
    return _FakeTransport(lambda url, headers: queue.pop(0))


def _connector(
    transport: Transport | None = None,
    *,
    token: str | None = TOKEN,
    base_url: str | None = None,
) -> SafetyCultureConnector:
    return SafetyCultureConnector(
        api_token=token,
        base_url=base_url,
        transport=transport if transport is not None else _feed(_INSPECTIONS),
    )


def _rows(
    connector: SafetyCultureConnector, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract("inspections", window) for row in batch.to_pylist()
    ]


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))


def test_inspection_stream_declares_fixed_types() -> None:
    spec = INSPECTIONS_SPEC
    assert spec.name == "inspections"
    assert spec.write_mode == "overwrite_partition"
    assert spec.primary_key == ("inspection_id",)
    assert spec.partition_by == ("event_date",)
    schema = spec.schema
    for column in ("created_at", "modified_at", "date_completed", "conducted_on"):
        assert schema.field(column).type == pa.timestamp("us", tz="UTC")
    for column in ("score", "max_score", "score_percentage"):
        assert schema.field(column).type == pa.float64()
        assert schema.field(column).nullable
    assert schema.field("duration").type == pa.int64()
    assert schema.field("archived").type == pa.bool_()
    assert schema.field("event_date").type == pa.date32()


# --- configuration (1.2) ----------------------------------------------------


def test_env_token_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SAFETYCULTURE_API_TOKEN", "sc-env-token")
    transport = _feed(_INSPECTIONS)
    counts = assert_connector_contract(_connector(transport, token=None), WINDOW)
    assert counts == {"inspections": 3}
    assert transport.calls[0][1]["Authorization"] == "Bearer sc-env-token"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SAFETYCULTURE_API_TOKEN", "sc-env-token")
    transport = _feed(_INSPECTIONS)
    list(_connector(transport).extract("inspections", WINDOW))
    assert transport.calls[0][1]["Authorization"] == f"Bearer {TOKEN}"


def test_constructor_base_url_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SAFETYCULTURE_BASE_URL", "https://env.example.test")
    transport = _feed(_INSPECTIONS)
    list(_connector(transport, base_url=DEFAULT_BASE_URL).extract("inspections", WINDOW))
    assert transport.calls[0][0].startswith(f"{DEFAULT_BASE_URL}/feed/inspections?")


def test_base_url_environment_selects_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SAFETYCULTURE_BASE_URL", "https://api.safetyculture.io")
    transport = _feed(_INSPECTIONS)
    list(_connector(transport).extract("inspections", WINDOW))
    assert transport.calls[0][0].startswith("https://api.safetyculture.io/feed/inspections?")


def test_missing_token_names_environment_variable() -> None:
    transport = _feed(_INSPECTIONS)
    connector = _connector(transport, token=None)
    with pytest.raises(ValueError, match="BALT_SAFETYCULTURE_API_TOKEN"):
        connector.extract("inspections", WINDOW)
    assert transport.calls == []  # failed before any request


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SAFETYCULTURE_API_TOKEN", "sc-settings-token")
    settings = SafetyCultureSettings()  # no connector, no other arguments
    assert settings.api_token == "sc-settings-token"
    assert settings.base_url == DEFAULT_BASE_URL
    token_description = SafetyCultureSettings.model_fields["api_token"].description
    base_description = SafetyCultureSettings.model_fields["base_url"].description
    assert token_description is not None
    assert "BALT_SAFETYCULTURE_API_TOKEN" in token_description
    assert base_description is not None
    assert "BALT_SAFETYCULTURE_BASE_URL" in base_description


# --- streams (1.3) -----------------------------------------------------------


def test_streams_declares_inspections() -> None:
    specs = _connector().streams()
    assert [spec.name for spec in specs] == ["inspections"]
    assert specs[0].schema.equals(INSPECTIONS_SPEC.schema, check_metadata=False)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "inspections" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_first_request_carries_auth_and_window_parameters() -> None:
    transport = _feed(_INSPECTIONS)
    list(_connector(transport).extract("inspections", WINDOW))
    url, headers = transport.calls[0]
    assert url == (
        "https://api.mitti.com/feed/inspections"
        "?modified_after=2023-11-14T22%3A00%3A00Z"
        "&modified_before=2023-11-14T23%3A00%3A00Z"
        "&archived=both&completed=both"
    )
    assert headers["Authorization"] == f"Bearer {TOKEN}"


# --- pagination (2.2) ---------------------------------------------------------


def test_next_page_followed_verbatim_across_pages() -> None:
    next_path = "/feed/inspections?modified_after=x&cursor=abc%2F123"
    transport = _paged(
        _page([_inspection(_MICRO, id="audit-micro")], next_page=next_path),
        _page([_inspection(_START, id="audit-start")]),
    )
    rows = _rows(_connector(transport))
    assert [row["inspection_id"] for row in rows] == _KEPT_IDS[:2]
    assert len(transport.calls) == 2
    # The returned path is joined onto the host verbatim: %2F survives.
    assert transport.calls[1][0] == DEFAULT_BASE_URL + next_path


def test_pagination_stops_at_null_next_page() -> None:
    transport = _feed(_INSPECTIONS)
    rows = _rows(_connector(transport))
    assert [row["inspection_id"] for row in rows] == _KEPT_IDS
    assert len(transport.calls) == 1


# --- window semantics (2.3) ---------------------------------------------------


def test_boundary_inspections_kept_and_dropped() -> None:
    rows = _rows(_connector())
    assert [row["inspection_id"] for row in rows] == _KEPT_IDS
    assert [row["name"] for row in rows] == ["at start", "microsecond precision", "later"]
    assert [row["modified_at"] for row in rows] == [_START, _MICRO, _LATER]


def test_historical_window_is_independent_of_current_time() -> None:
    historical = ExtractWindow(
        start=datetime(2014, 1, 28, tzinfo=UTC),
        end=datetime(2014, 1, 29, tzinfo=UTC),
        partition_column="event_date",
    )
    old = _inspection(
        datetime(2014, 1, 28, 23, 14, 23, tzinfo=UTC),
        id="audit-2014",
        created_at="2014-01-28T23:14:23.000Z",
        modified_at="2014-01-28T23:14:23.000Z",
    )
    # The fake ignores the requested bounds (undocumented API boundary
    # handling); only the connector's client-side filter selects rows.
    transport = _feed([old, _inspection(_START, id="audit-recent")])
    rows = _rows(_connector(transport), historical)
    assert [row["inspection_id"] for row in rows] == ["audit-2014"]
    url = transport.calls[0][0]
    assert "modified_after=2014-01-28T00%3A00%3A00Z" in url
    assert "modified_before=2014-01-29T00%3A00%3A00Z" in url


# --- spec-driven parsing and ordering (2.4) -----------------------------------


def test_declared_field_missing_from_response_raises_with_zero_batches() -> None:
    row = _inspection(_MICRO)
    del row["score_percentage"]
    connector = _connector(_feed([row]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'score_percentage'") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "inspections" in str(excinfo.value)


def test_undeclared_feed_fields_leave_stream_unchanged() -> None:
    row = _inspection(
        _MICRO,
        id="audit-extras",
        document_no="DOC-42",
        web_report_link="https://example.test/r/42",
        organisation_id="org-1",
        personnel=[{"id": "user-1"}],
        date_modified="2023-11-14T22:13:20.000Z",
    )
    batches = list(_connector(_feed([row])).extract("inspections", WINDOW))
    assert batches
    for batch in batches:
        assert batch.schema.equals(INSPECTIONS_SPEC.schema, check_metadata=False)
    emitted = batches[0].to_pylist()[0]
    assert "document_no" not in emitted
    assert "web_report_link" not in emitted
    assert "organisation_id" not in emitted
    assert "personnel" not in emitted
    assert emitted["inspection_id"] == "audit-extras"


def test_shuffled_page_order_emits_identical_batches() -> None:
    page_one = [_inspection(_MICRO, id="audit-micro"), _inspection(_START, id="audit-start")]
    page_two = [_inspection(_LATER, id="audit-later")]
    forward = _paged(
        _page(page_one, next_page="/feed/inspections?page=2"),
        _page(page_two),
    )
    backward = _paged(
        _page(page_two, next_page="/feed/inspections?page=2"),
        _page(page_one),
    )
    first = list(_connector(forward).extract("inspections", WINDOW))
    second = list(_connector(backward).extract("inspections", WINDOW))
    assert [row["inspection_id"] for row in first[0].to_pylist()] == _KEPT_IDS
    assert len(first) == len(second)
    assert all(a.equals(b) for a, b in zip(first, second, strict=True))


def test_batches_are_capped_at_ten_thousand_rows() -> None:
    inspections = [_inspection(_START, id=f"audit-{index:05d}") for index in range(10_001)]
    batches = list(_connector(_feed(inspections)).extract("inspections", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    for batch in batches:
        assert batch.schema.equals(INSPECTIONS_SPEC.schema, check_metadata=False)


# --- timestamp precision (2.5) ------------------------------------------------


def test_rfc3339_values_round_trip_to_utc_and_event_date() -> None:
    window = ExtractWindow(
        start=datetime(2014, 1, 28, tzinfo=UTC),
        end=datetime(2014, 1, 29, tzinfo=UTC),
        partition_column="event_date",
    )
    row = _inspection(
        datetime(2014, 1, 28, 23, 14, 23, tzinfo=UTC),
        id="audit-2014",
        created_at="2014-01-28T23:14:23.000Z",
        modified_at="2014-01-28T23:14:23.000Z",
        date_completed="2014-01-28T23:20:00.000Z",
        conducted_on="2014-01-28T23:00:00.000Z",
    )
    batches = list(_connector(_feed([row])).extract("inspections", window))
    emitted = batches[0].to_pylist()[0]
    exact = datetime(2014, 1, 28, 23, 14, 23, tzinfo=UTC)
    assert emitted["created_at"] == exact
    assert emitted["modified_at"] == exact
    assert emitted["date_completed"] == datetime(2014, 1, 28, 23, 20, tzinfo=UTC)
    assert emitted["conducted_on"] == datetime(2014, 1, 28, 23, 0, tzinfo=UTC)
    assert emitted["event_date"] == date(2014, 1, 28)
    assert batches[0].schema.field("modified_at").type == pa.timestamp("us", tz="UTC")


# --- failure translation (3.1, 4.4) --------------------------------------------


def test_http_401_raises_with_status_and_reported_message() -> None:
    body = json.dumps({"code": 7, "message": "Invalid or expired token", "details": []})
    transport = _FakeTransport(
        lambda url, headers: TransportResponse(status=401, body=body)
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SafetyCultureApiError, match="HTTP 401") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "Invalid or expired token" in message
    assert "BALT_SAFETYCULTURE_API_TOKEN" in message
    assert "feed/inspections" in message


def test_http_429_includes_rate_limit_context() -> None:
    body = json.dumps({"code": 8, "message": "Rate limit exceeded", "details": []})
    transport = _FakeTransport(
        lambda url, headers: TransportResponse(
            status=429,
            body=body,
            headers={
                "x-ratelimit-limit": "1000",
                "x-ratelimit-remaining": "0",
                "x-ratelimit-reset": "1700000000",
            },
        )
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SafetyCultureApiError, match="HTTP 429") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    message = str(excinfo.value)
    assert "Rate limit exceeded" in message
    assert "x-ratelimit-limit=1000" in message
    assert "x-ratelimit-remaining=0" in message
    assert "x-ratelimit-reset=1700000000" in message


def test_api_error_status_shape_raises_actionable_error() -> None:
    body = json.dumps(
        {"code": 3, "message": "inspections feed is disabled for this organisation", "details": []}
    )
    transport = _FakeTransport(
        lambda url, headers: TransportResponse(status=200, body=body)
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SafetyCultureApiError, match="inspections feed is disabled") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "feed/inspections" in str(excinfo.value)


def test_connection_failure_raises_connection_error() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> TransportResponse:
        raise urllib.error.URLError("connection refused")

    transport = _FakeTransport(handle)
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="safetyculture feed request") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "feed/inspections" in str(excinfo.value)


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(
        lambda url, headers: TransportResponse(status=200, body="<html>bad gateway</html>")
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_body_missing_metadata_and_data_raises_parse_error() -> None:
    transport = _FakeTransport(
        lambda url, headers: TransportResponse(status=200, body=json.dumps({"foo": 1}))
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="metadata"):
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_failed_page_mid_pagination_emits_no_batches() -> None:
    failure = TransportResponse(
        status=503,
        body=json.dumps({"code": 14, "message": "backend unavailable", "details": []}),
    )
    transport = _paged(
        _page([_inspection(_MICRO, id="audit-micro")], next_page="/feed/inspections?page=2"),
        failure,
    )
    connector = _connector(transport)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SafetyCultureApiError, match="HTTP 503") as excinfo:
        for batch in connector.extract("inspections", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "backend unavailable" in str(excinfo.value)
    assert len(transport.calls) == 2


# --- contract acceptance (4.1-4.3) ---------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"inspections": 3}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_feed([]))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"inspections": 0}
    batches = list(connector.extract("inspections", WINDOW))
    assert batches == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = list(connector.extract("inspections", WINDOW))
    second = list(connector.extract("inspections", WINDOW))
    assert first  # the rerun compared real batches, not two empty results
    assert len(first) == len(second)
    assert all(a.equals(b) for a, b in zip(first, second, strict=True))


# --- schema drift (4.5) ---------------------------------------------------------


def test_sparse_declared_field_emits_null_without_raising() -> None:
    scored = _inspection(_MICRO, id="audit-scored", score_percentage=91.0)
    sparse = _inspection(_START, id="audit-unscored")
    del sparse["score_percentage"]  # absent on this row only
    rows = _rows(_connector(_feed([scored, sparse])))
    by_id = {row["inspection_id"]: row for row in rows}
    assert by_id["audit-scored"]["score_percentage"] == 91.0
    assert by_id["audit-unscored"]["score_percentage"] is None
