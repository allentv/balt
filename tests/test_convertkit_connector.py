"""Unit tests for the ConvertKit connector: checklist cases + drift scenarios.

The Kit v4 endpoints are reached only through the injectable transport seam,
so every response is a sanitized inline fixture and no network is involved.
The five-case checklist (populated / empty / idempotent / error / schema
drift) from AGENTS.md is joined by the window, pagination, ordering, and
request-construction cases from this change's tasks.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.convertkit import (
    CAMPAIGNS_SPEC,
    SUBSCRIBERS_SPEC,
    ConvertKitAPIError,
    ConvertKitConnector,
    ConvertKitSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

API_KEY = "sanitized-kit-api-key"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_SUBSCRIBERS_PATH = "/v4/subscribers"
_BROADCASTS_PATH = "/v4/broadcasts"


def _subscriber(sub_id: int, created_at: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Kit subscriber payload; ``fields`` override declared defaults."""
    declared: dict[str, Any] = {
        "email_address": f"user{sub_id}@example.com",
        "state": "active",
        "first_name": f"User{sub_id}",
        "created_at": created_at,
        "updated_at": created_at,
        # Undeclared extras the real API returns: never projected.
        "fields": {"website": "https://example.com"},
        "tags": [{"id": 1, "name": "newsletter"}],
        "attribution": {"source": "landing page"},
    }
    declared.update(fields)
    return {"id": sub_id, **declared}


def _broadcast(b_id: int, created_at: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Kit broadcast payload; ``fields`` override declared defaults."""
    declared: dict[str, Any] = {
        "subject": f"Newsletter {b_id}",
        "status": "sent",
        "created_at": created_at,
        "send_at": created_at,
        "published_at": created_at,
        "content": "<html>...</html>",
    }
    declared.update(fields)
    return {"id": b_id, **declared}


def _page(
    record_key: str,
    records: list[dict[str, Any]],
    *,
    cursor: str | None = None,
    has_next: bool = False,
) -> TransportResponse:
    pagination: dict[str, Any] = {
        "has_previous_page": cursor is not None,
        "has_next_page": has_next,
        "end_cursor": cursor,
    }
    payload = {record_key: records, "pagination": pagination}
    return TransportResponse(status=200, body=json.dumps(payload))


class _FakeTransport:
    """Records every call; routes canned responses by URL path (empty page by default)."""

    def __init__(
        self,
        responses: dict[str, list[TransportResponse]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = (
            {path: list(pages) for path, pages in responses.items()}
            if responses is not None
            else None
        )
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        path = urlparse(url).path
        record_key = "subscribers" if path.endswith("/subscribers") else "broadcasts"
        if self._responses is None:
            return _page(record_key, [])
        queue = self._responses.get(path)
        if queue:
            return queue.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> ConvertKitConnector:
    return ConvertKitConnector(
        API_KEY,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_convertkit_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_CONVERTKIT_API_KEY", raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONVERTKIT_API_KEY", "env-kit-key")
    settings = ConvertKitSettings()  # no connector arguments involved
    assert settings.api_key == "env-kit-key"
    description = ConvertKitSettings.model_fields["api_key"].description or ""
    assert "BALT_CONVERTKIT_API_KEY" in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONVERTKIT_API_KEY", "env-kit-key")
    transport = _FakeTransport()
    list(ConvertKitConnector(transport=transport).extract("subscribers", WINDOW))
    _url, headers = transport.calls[0]
    assert headers["X-Kit-Api-Key"] == "env-kit-key"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONVERTKIT_API_KEY", "env-kit-key")
    transport = _FakeTransport()
    list(_connector(transport).extract("subscribers", WINDOW))
    _url, headers = transport.calls[0]
    assert headers["X-Kit-Api-Key"] == API_KEY


def test_missing_config_names_environment_variable() -> None:
    connector = ConvertKitConnector(transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_CONVERTKIT_API_KEY"):
        connector.extract("subscribers", WINDOW)


# --- streams (1.2) -----------------------------------------------------------


def test_streams_declares_both_specs() -> None:
    assert _connector().streams() == (SUBSCRIBERS_SPEC, CAMPAIGNS_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'subscribers'" in str(excinfo.value)
    assert "'campaigns'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_subscribers_request_carries_header_and_window_derived_params() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("subscribers", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "api.kit.com"
    assert parsed.path == _SUBSCRIBERS_PATH
    query = parse_qs(parsed.query)
    assert query["status"] == ["all"]
    assert query["sort_field"] == ["created_at"]
    assert query["sort_order"] == ["asc"]
    assert query["per_page"] == ["500"]
    # Day-padded server prefilter derived from the window (never wall clock).
    assert query["created_after"] == ["2025-12-31"]
    assert query["created_before"] == ["2026-01-02"]
    assert "after" not in query
    # The key appears only in the header, never in the URL.
    assert API_KEY not in url
    assert headers["X-Kit-Api-Key"] == API_KEY
    assert "Authorization" not in headers


def test_campaigns_request_sends_no_date_filter() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("campaigns", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == _BROADCASTS_PATH
    query = parse_qs(parsed.query)
    assert query["per_page"] == ["500"]
    # sent_after/sent_before act on send time, not creation time: never sent.
    assert "sent_after" not in query
    assert "sent_before" not in query
    assert "created_after" not in query
    assert API_KEY not in url
    assert headers["X-Kit-Api-Key"] == API_KEY


# --- window semantics (spec) --------------------------------------------------


def test_boundary_records_kept_at_start_dropped_at_end() -> None:
    records = [
        _subscriber(1, "2026-01-01T09:59:00Z"),
        _subscriber(2, "2026-01-01T10:00:00Z"),
        _subscriber(3, "2026-01-01T11:59:00Z"),
        _subscriber(4, "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", records)]})
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert [row["id"] for row in rows] == [2, 3]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    records = [
        _subscriber(1, "2023-06-15T08:00:00Z"),
        _subscriber(2, "2023-06-16T08:00:00Z"),  # outside the window
    ]
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", records)]})
    rows = _rows_of(_connector(transport).extract("subscribers", window))
    assert [row["id"] for row in rows] == [1]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["created_after"] == ["2023-06-14"]
    assert query["created_before"] == ["2023-06-17"]


def test_campaigns_filtered_client_side_only() -> None:
    records = [
        _broadcast(701, "2026-01-01T09:59:00Z"),
        _broadcast(702, "2026-01-01T11:00:00Z"),
        _broadcast(703, "2026-01-01T13:00:00Z"),
    ]
    transport = _FakeTransport({_BROADCASTS_PATH: [_page("broadcasts", records)]})
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert [row["id"] for row in rows] == [702]


# --- pagination, ordering, batching (2.2) -------------------------------------


def test_multi_page_cursor_pagination_emits_every_record() -> None:
    page1 = [_subscriber(1, "2026-01-01T10:05:00Z")]
    page2 = [_subscriber(2, "2026-01-01T10:15:00Z")]
    page3 = [_subscriber(3, "2026-01-01T11:45:00Z")]
    transport = _FakeTransport(
        {
            _SUBSCRIBERS_PATH: [
                _page("subscribers", page1, cursor="cursor-1", has_next=True),
                _page("subscribers", page2, cursor="cursor-2", has_next=True),
                _page("subscribers", page3),
            ]
        }
    )
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert [row["id"] for row in rows] == [1, 2, 3]
    assert len(transport.calls) == 3
    first, second, third = (parse_qs(urlparse(call[0]).query) for call in transport.calls)
    assert "after" not in first
    assert second["after"] == ["cursor-1"]
    assert third["after"] == ["cursor-2"]


def test_paging_stops_at_last_page() -> None:
    transport = _FakeTransport(
        {_SUBSCRIBERS_PATH: [_page("subscribers", [_subscriber(1, "2026-01-01T10:05:00Z")])]}
    )
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert len(rows) == 1
    assert len(transport.calls) == 1  # has_next_page false: no further request


def test_shuffled_page_order_emits_identical_batches() -> None:
    tie_a = _subscriber(1, "2026-01-01T10:15:00Z")
    tie_b = _subscriber(2, "2026-01-01T10:15:00Z")  # created_at tie
    late = _subscriber(3, "2026-01-01T10:45:00Z")
    forward = _FakeTransport(
        {
            _SUBSCRIBERS_PATH: [
                _page("subscribers", [tie_a, tie_b], cursor="cursor-1", has_next=True),
                _page("subscribers", [late]),
            ]
        }
    )
    shuffled = _FakeTransport(
        {
            _SUBSCRIBERS_PATH: [
                _page("subscribers", [late], cursor="cursor-1", has_next=True),
                _page("subscribers", [tie_b, tie_a]),
            ]
        }
    )
    rows_forward = _rows_of(_connector(forward).extract("subscribers", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("subscribers", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["id"] for row in rows_forward] == [1, 2, 3]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.convertkit.connector._BATCH_ROWS", 2)
    records = [_subscriber(i, f"2026-01-01T10:0{i}:00Z") for i in range(1, 6)]
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", records)]})
    batches = list(_connector(transport).extract("subscribers", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(SUBSCRIBERS_SPEC.schema, check_metadata=False)


# --- timestamp derivation (2.3) -----------------------------------------------


def test_created_at_round_trips_to_exact_utc_timestamp_and_date() -> None:
    window = ExtractWindow(
        start=datetime(2026, 5, 4, tzinfo=UTC),
        end=datetime(2026, 5, 5, tzinfo=UTC),
    )
    record = _subscriber(101, "2026-05-04T11:43:55Z")
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", [record])]})
    batches = list(_connector(transport).extract("subscribers", window))
    assert len(batches) == 1
    assert batches[0].schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    row = batches[0].to_pylist()[0]
    assert row["created_at"] == datetime(2026, 5, 4, 11, 43, 55, tzinfo=UTC)
    assert row["event_date"] == date(2026, 5, 4)


# --- schema drift and projection (spec) ---------------------------------------


def test_declared_missing_field_raises_with_zero_batches() -> None:
    record = _subscriber(101, "2026-01-01T10:30:00Z")
    del record["email_address"]
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", [record])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="email_address") as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    assert "'subscribers'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    record = _subscriber(101, "2026-01-01T10:30:00Z")
    record["referrer"] = "https://example.org"
    record["locale"] = "en-US"
    transport = _FakeTransport({_SUBSCRIBERS_PATH: [_page("subscribers", [record])]})
    batches = list(_connector(transport).extract("subscribers", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(SUBSCRIBERS_SPEC.schema, check_metadata=False)
    for name in ("referrer", "locale", "fields", "tags", "attribution", "content"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    full = _subscriber(101, "2026-01-01T10:15:00Z")
    missing = _subscriber(102, "2026-01-01T10:30:00Z")
    del missing["first_name"]
    nulled = _subscriber(103, "2026-01-01T10:45:00Z", first_name=None)
    transport = _FakeTransport(
        {_SUBSCRIBERS_PATH: [_page("subscribers", [full, missing, nulled])]}
    )
    rows = _rows_of(_connector(transport).extract("subscribers", WINDOW))
    assert rows[0]["first_name"] == "User101"
    assert rows[1]["first_name"] is None
    assert rows[2]["first_name"] is None


# --- empty window (case 2) ----------------------------------------------------


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport answers empty pages for any path
    assert list(connector.extract("subscribers", WINDOW)) == []
    for spec in connector.streams():
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"subscribers": 0, "campaigns": 0}


# --- failure translation (case 4) ----------------------------------------------


def test_401_raises_with_status_endpoint_and_api_error_body() -> None:
    body = json.dumps({"error": "The provided API key is invalid."})
    transport = _FakeTransport(
        {_SUBSCRIBERS_PATH: [TransportResponse(status=401, body=body)]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConvertKitAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert _SUBSCRIBERS_PATH in message
    assert "The provided API key is invalid." in message
    assert emitted == []


def test_500_raises_with_status_endpoint_and_body_snippet() -> None:
    body = json.dumps({"error": "Internal server error, try again later."})
    transport = _FakeTransport(
        {_BROADCASTS_PATH: [TransportResponse(status=500, body=body)]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConvertKitAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert _BROADCASTS_PATH in message
    assert "Internal server error" in message
    assert emitted == []


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="convertkit connection failed") as excinfo:
        list(_connector(transport).extract("subscribers", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    "body",
    [
        "<html>not json</html>",
        '["not", "an", "object"]',
        '{"subscribers": "not a list"}',
    ],
)
def test_malformed_payload_raises_value_error_without_batches(body: str) -> None:
    transport = _FakeTransport(
        {_SUBSCRIBERS_PATH: [TransportResponse(status=200, body=body)]}
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON"):
        emitted.extend(_connector(transport).extract("subscribers", WINDOW))
    assert emitted == []


# --- contract acceptance (case 1, case 3) ---------------------------------------


def test_1_populated_window_passes_contract() -> None:
    subscriber_records = [
        _subscriber(101, "2026-01-01T10:30:00Z"),
        _subscriber(102, "2026-01-01T11:30:00Z"),
    ]
    broadcast_records = [_broadcast(701, "2026-01-01T11:00:00Z")]

    def responses() -> dict[str, list[TransportResponse]]:
        return {
            _SUBSCRIBERS_PATH: [_page("subscribers", list(subscriber_records))],
            _BROADCASTS_PATH: [_page("broadcasts", list(broadcast_records))],
        }

    counts = assert_connector_contract(_connector(_FakeTransport(responses())), WINDOW)
    assert counts == {"subscribers": 2, "campaigns": 1}
    batches = list(_connector(_FakeTransport(responses())).extract("subscribers", WINDOW))
    row = batches[0].to_pylist()[0]
    assert row["id"] == 101
    assert row["email_address"] == "user101@example.com"
    assert row["created_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    subscriber_records = [
        _subscriber(102, "2026-01-01T11:30:00Z"),
        _subscriber(101, "2026-01-01T10:30:00Z"),
    ]
    broadcast_records = [
        _broadcast(702, "2026-01-01T11:45:00Z"),
        _broadcast(701, "2026-01-01T10:15:00Z"),
    ]

    def responses() -> dict[str, list[TransportResponse]]:
        return {
            _SUBSCRIBERS_PATH: [_page("subscribers", list(subscriber_records))],
            _BROADCASTS_PATH: [_page("broadcasts", list(broadcast_records))],
        }

    first = _rows_of(_connector(_FakeTransport(responses())).extract("subscribers", WINDOW))
    first += _rows_of(_connector(_FakeTransport(responses())).extract("campaigns", WINDOW))
    second = _rows_of(_connector(_FakeTransport(responses())).extract("subscribers", WINDOW))
    second += _rows_of(_connector(_FakeTransport(responses())).extract("campaigns", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == [101, 102, 701, 702]
