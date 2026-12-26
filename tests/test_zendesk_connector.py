"""Unit tests for the Zendesk connector: AGENTS.md's five mandated cases.

``GET /api/v2/incremental/{stream}/cursor.json`` is reached only through the
injectable transport seam, so every response is a sanitized inline fixture and
no network is involved. The five-case checklist (populated / empty /
idempotent / error / schema drift) is joined by the request-shape, pagination,
boundary, dedupe, config, and ordering cases from this change's tasks.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.zendesk import (
    TICKETS_SPEC,
    USERS_SPEC,
    TransportResponse,
    ZendeskConnector,
    ZendeskSettings,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://example.zendesk.com"
EMAIL = "etl@example.com"
API_TOKEN = "sanitized-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

#: floor(WINDOW.start) in epoch seconds: 2026-01-01T10:00:00Z.
START_TIME = "1767261600"


def _basic(email: str, token: str) -> str:
    return "Basic " + base64.b64encode(f"{email}/token:{token}".encode()).decode("ascii")


def _ticket(ticket_id: int, updated_at: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Zendesk ticket payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "created_at": "2026-01-01T08:00:00Z",
        "updated_at": updated_at,
        "status": "open",
        "priority": "normal",
        "subject": f"Ticket {ticket_id}",
        "assignee_id": 42001,
        "requester_id": 33001,
    }
    declared.update(fields)
    return {
        "id": ticket_id,
        **declared,
        "url": f"{BASE_URL}/api/v2/tickets/{ticket_id}.json",
        "via": {"channel": "web"},
        "tags": ["billing"],
        "custom_fields": [{"id": 4, "value": "x"}],
    }


def _user(user_id: int, updated_at: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Zendesk user payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "created_at": "2026-01-01T08:00:00Z",
        "updated_at": updated_at,
        "name": f"User {user_id}",
        "email": f"user{user_id}@example.com",
        "role": "end-user",
        "active": True,
    }
    declared.update(fields)
    return {"id": user_id, **declared, "time_zone": "UTC", "photo": None}


def _page(
    *,
    tickets: list[dict[str, Any]] | None = None,
    users: list[dict[str, Any]] | None = None,
    cursor: str | None = None,
    end_of_stream: bool = True,
) -> TransportResponse:
    payload: dict[str, Any] = {
        "tickets": tickets if tickets is not None else [],
        "users": users if users is not None else [],
        "end_of_stream": end_of_stream,
        # Never used for termination (Zendesk documents count as unreliable).
        "count": len(tickets or []) + len(users or []),
    }
    if cursor is not None:
        payload["after_cursor"] = cursor
    return TransportResponse(status=200, body=json.dumps(payload))


TICKET_PAYLOAD: list[dict[str, Any]] = [
    _ticket(9001, "2026-01-01T10:30:00Z"),
    _ticket(
        9002,
        "2026-01-01T11:15:00Z",
        status="solved",
        priority=None,
        subject="Refund request",
        assignee_id=None,
        requester_id=33002,
    ),
]

USER_PAYLOAD: list[dict[str, Any]] = [_user(7001, "2026-01-01T10:45:00Z")]

#: The payloads projected onto the declared schemas — what extract() must emit
#: (``event_date`` is derived from ``updated_at``).
TICKET_ROWS: list[dict[str, Any]] = [
    {
        "id": 9001,
        "created_at": datetime(2026, 1, 1, 8, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "status": "open",
        "priority": "normal",
        "subject": "Ticket 9001",
        "assignee_id": 42001,
        "requester_id": 33001,
        "event_date": date(2026, 1, 1),
    },
    {
        "id": 9002,
        "created_at": datetime(2026, 1, 1, 8, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 1, 11, 15, tzinfo=UTC),
        "status": "solved",
        "priority": None,
        "subject": "Refund request",
        "assignee_id": None,
        "requester_id": 33002,
        "event_date": date(2026, 1, 1),
    },
]

USER_ROWS: list[dict[str, Any]] = [
    {
        "id": 7001,
        "created_at": datetime(2026, 1, 1, 8, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 1, 10, 45, tzinfo=UTC),
        "name": "User 7001",
        "email": "user7001@example.com",
        "role": "end-user",
        "active": True,
        "event_date": date(2026, 1, 1),
    },
]


class _FakeTransport:
    """Records every call; replays canned responses (or empty pages forever)."""

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return _page()
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> ZendeskConnector:
    return ZendeskConnector(
        BASE_URL,
        EMAIL,
        API_TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_ZENDESK_BASE_URL",
        "BALT_ZENDESK_EMAIL",
        "BALT_ZENDESK_API_TOKEN",
    ):
        monkeypatch.delenv(name, raising=False)


# --- configuration (1.2) -----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZENDESK_BASE_URL", "https://env.zendesk.com")
    monkeypatch.setenv("BALT_ZENDESK_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_ZENDESK_API_TOKEN", "env-api-token")
    settings = ZendeskSettings()  # no connector arguments involved
    assert settings.base_url == "https://env.zendesk.com"
    assert settings.email == "env@example.com"
    assert settings.api_token == "env-api-token"
    for field_name, variable in (
        ("base_url", "BALT_ZENDESK_BASE_URL"),
        ("email", "BALT_ZENDESK_EMAIL"),
        ("api_token", "BALT_ZENDESK_API_TOKEN"),
    ):
        description = ZendeskSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZENDESK_BASE_URL", "https://env.zendesk.com")
    monkeypatch.setenv("BALT_ZENDESK_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_ZENDESK_API_TOKEN", "env-api-token")
    transport = _FakeTransport()
    list(ZendeskConnector(transport=transport).extract("tickets", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.zendesk.com"
    assert headers["Authorization"] == _basic("env@example.com", "env-api-token")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ZENDESK_BASE_URL", "https://env.zendesk.com")
    monkeypatch.setenv("BALT_ZENDESK_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_ZENDESK_API_TOKEN", "env-api-token")
    transport = _FakeTransport()
    list(
        ZendeskConnector(BASE_URL, EMAIL, API_TOKEN, transport=transport).extract(
            "tickets", WINDOW
        )
    )
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "example.zendesk.com"
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"email": EMAIL, "api_token": API_TOKEN}, "BALT_ZENDESK_BASE_URL"),
        ({"base_url": BASE_URL, "api_token": API_TOKEN}, "BALT_ZENDESK_EMAIL"),
        ({"base_url": BASE_URL, "email": EMAIL}, "BALT_ZENDESK_API_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = ZendeskConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("tickets", WINDOW)


# --- streams (1.2) -----------------------------------------------------------


def test_streams_declares_both_specs() -> None:
    assert _connector().streams() == (TICKETS_SPEC, USERS_SPEC)


def test_streams_do_not_contact_the_api() -> None:
    transport = _FakeTransport()
    assert _connector(transport).streams() == (TICKETS_SPEC, USERS_SPEC)
    assert transport.calls == []


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'tickets'" in str(excinfo.value)
    assert "'users'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_initial_request_uses_endpoint_start_time_and_basic_auth() -> None:
    transport = _FakeTransport([_page(tickets=TICKET_PAYLOAD)])
    list(_connector(transport).extract("tickets", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "example.zendesk.com"
    assert parsed.path == "/api/v2/incremental/tickets/cursor.json"
    query = parse_qs(parsed.query)
    assert query["start_time"] == [START_TIME]
    assert "cursor" not in query
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


# --- window semantics (2.2) ---------------------------------------------------


def test_boundary_records_kept_at_start_dropped_at_end() -> None:
    tickets = [
        _ticket(9001, "2026-01-01T09:59:00Z"),
        _ticket(9002, "2026-01-01T10:00:00Z"),
        _ticket(9003, "2026-01-01T11:59:00Z"),
        _ticket(9004, "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport([_page(tickets=tickets)])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert [row["id"] for row in rows] == [9002, 9003]


def test_pagination_stops_at_window_end_without_another_page() -> None:
    tickets = [
        _ticket(9001, "2026-01-01T10:30:00Z"),
        _ticket(9002, "2026-01-01T12:00:00Z"),
    ]
    transport = _FakeTransport([_page(tickets=tickets, cursor="cursor-1", end_of_stream=False)])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert [row["id"] for row in rows] == [9001]
    assert len(transport.calls) == 1  # no page requested after the record at window.end


def test_multi_page_cursor_pagination_follows_after_cursor() -> None:
    page1 = _page(
        tickets=[_ticket(9001, "2026-01-01T10:05:00Z")],
        cursor="cursor-1",
        end_of_stream=False,
    )
    page2 = _page(
        tickets=[_ticket(9002, "2026-01-01T10:15:00Z")],
        cursor="cursor-2",
        end_of_stream=False,
    )
    page3 = _page(tickets=[_ticket(9003, "2026-01-01T11:45:00Z")])
    transport = _FakeTransport([page1, page2, page3])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert [row["id"] for row in rows] == [9001, 9002, 9003]
    assert len(transport.calls) == 3
    first, second, third = (parse_qs(urlparse(call[0]).query) for call in transport.calls)
    assert first["start_time"] == [START_TIME]
    assert "cursor" not in first
    assert second["cursor"] == ["cursor-1"]
    assert "start_time" not in second  # never restart the stream once a cursor is issued
    assert third["cursor"] == ["cursor-2"]
    assert "start_time" not in third


def test_end_of_stream_stops_pagination_immediately() -> None:
    page = _page(tickets=[_ticket(9001, "2026-01-01T10:30:00Z")], cursor="cursor-1")
    transport = _FakeTransport([page])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert len(rows) == 1
    assert len(transport.calls) == 1  # end_of_stream wins over the dangling cursor


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    tickets = [
        _ticket(9001, "2023-06-15T08:00:00Z"),
        _ticket(9002, "2023-06-16T08:00:00Z"),  # beyond the window end
    ]
    transport = _FakeTransport([_page(tickets=tickets, cursor="cursor-1", end_of_stream=False)])
    rows = _rows_of(_connector(transport).extract("tickets", window))
    assert [row["id"] for row in rows] == [9001]
    assert len(transport.calls) == 1
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["start_time"] == ["1686787200"]  # 2023-06-15T00:00:00Z


def test_record_repeated_across_pages_emitted_once() -> None:
    repeated = _ticket(9001, "2026-01-01T10:30:00Z")
    page1 = _page(tickets=[repeated], cursor="cursor-1", end_of_stream=False)
    page2 = _page(tickets=[repeated, _ticket(9002, "2026-01-01T10:45:00Z")])
    transport = _FakeTransport([page1, page2])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert [row["id"] for row in rows] == [9001, 9002]


# --- projection, ordering, batching (2.3) -------------------------------------


def test_null_value_is_not_schema_drift() -> None:
    payload = [_ticket(9001, "2026-01-01T10:30:00Z", priority=None, assignee_id=None)]
    transport = _FakeTransport([_page(tickets=payload)])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert rows[0]["priority"] is None
    assert rows[0]["assignee_id"] is None


def test_timestamps_round_trip_to_utc_timestamp_and_event_date() -> None:
    transport = _FakeTransport([_page(tickets=TICKET_PAYLOAD)])
    batches = list(_connector(transport).extract("tickets", WINDOW))
    assert len(batches) == 1
    schema = batches[0].schema
    assert schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    assert schema.field("updated_at").type == pa.timestamp("us", tz="UTC")
    assert schema.field("event_date").type == pa.date32()
    row = batches[0].to_pylist()[0]
    assert row["updated_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)


def test_offset_timestamp_normalises_to_utc() -> None:
    payload = [_ticket(9001, "2026-01-01T16:30:00+05:30")]  # 11:00Z, inside the window
    transport = _FakeTransport([_page(tickets=payload)])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert rows[0]["updated_at"] == datetime(2026, 1, 1, 11, 0, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_tied_updated_at_orders_by_id() -> None:
    payload = [
        _ticket(9002, "2026-01-01T10:15:00Z"),
        _ticket(9001, "2026-01-01T10:15:00Z"),
    ]
    transport = _FakeTransport([_page(tickets=payload)])
    rows = _rows_of(_connector(transport).extract("tickets", WINDOW))
    assert [row["id"] for row in rows] == [9001, 9002]


def test_shuffled_page_order_emits_identical_batches() -> None:
    tie_a = _ticket(9001, "2026-01-01T10:15:00Z")
    tie_b = _ticket(9002, "2026-01-01T10:15:00Z")  # tied updated_at
    late = _ticket(9003, "2026-01-01T10:45:00Z")
    forward = _FakeTransport(
        [
            _page(tickets=[tie_a, tie_b], cursor="cursor-1", end_of_stream=False),
            _page(tickets=[late]),
        ]
    )
    shuffled = _FakeTransport(
        [
            _page(tickets=[late], cursor="cursor-1", end_of_stream=False),
            _page(tickets=[tie_b, tie_a]),
        ]
    )
    rows_forward = _rows_of(_connector(forward).extract("tickets", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("tickets", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["id"] for row in rows_forward] == [9001, 9002, 9003]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.zendesk.connector._BATCH_ROWS", 2)
    tickets = [_ticket(9001 + i, f"2026-01-01T10:0{i}:00Z") for i in range(5)]
    transport = _FakeTransport([_page(tickets=tickets)])
    batches = list(_connector(transport).extract("tickets", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(TICKETS_SPEC.schema, check_metadata=False)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    page = _page(tickets=TICKET_PAYLOAD, users=USER_PAYLOAD)
    transport = _FakeTransport([page, page])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"tickets": len(TICKET_ROWS), "users": len(USER_ROWS)}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport always answers an empty 200 page
    assert list(connector.extract("tickets", WINDOW)) == []
    table = to_table(TICKETS_SPEC, connector.extract("tickets", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(TICKETS_SPEC.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"tickets": 0, "users": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    page = _page(tickets=TICKET_PAYLOAD, users=USER_PAYLOAD)
    transport = _FakeTransport([page, page])
    connector = _connector(transport)
    first = _rows_of(connector.extract("tickets", WINDOW))
    second = _rows_of(connector.extract("tickets", WINDOW))
    assert first == second
    assert first == TICKET_ROWS


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "JSON"),
        (json.dumps(["not", "an", "object"]), "JSON object"),
        (json.dumps({"end_of_stream": True}), "tickets"),
    ],
)
def test_4_malformed_payload_raises_with_zero_batches(body: str, needle: str) -> None:
    """Case 4a — a failed payload emits zero batches."""
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract("tickets", WINDOW))
    assert emitted == []


def test_4_rejected_credentials_raise_with_reported_context() -> None:
    """Case 4b — the API's reported failure context reaches the error message."""
    body = json.dumps({"error": "Unauthorized", "description": "Authentication failed"})
    transport = _FakeTransport([TransportResponse(status=401, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("tickets", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "/api/v2/incremental/tickets/cursor.json" in message
    assert "Unauthorized" in message
    assert "Authentication failed" in message
    assert emitted == []


def test_4_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("tickets", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_5_missing_declared_field_raises_with_zero_batches() -> None:
    """Case 5a — a declared column missing from the source raises, never NULL-fills."""
    incomplete = [{key: value for key, value in row.items() if key != "subject"}
                  for row in TICKET_PAYLOAD]
    transport = _FakeTransport([_page(tickets=incomplete)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="subject") as excinfo:
        emitted.extend(_connector(transport).extract("tickets", WINDOW))
    assert "'tickets'" in str(excinfo.value)
    assert emitted == []


def test_5_extra_source_field_leaves_stream_unchanged() -> None:
    """Case 5b — a source column added after the spec was declared changes nothing."""
    enriched = [{**row, "follower_ids": [33001]} for row in TICKET_PAYLOAD]
    transport = _FakeTransport([_page(tickets=enriched)])
    batches = list(_connector(transport).extract("tickets", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(TICKETS_SPEC.schema, check_metadata=False)
    assert "follower_ids" not in batches[0].schema.names
    assert _rows_of(iter(batches)) == TICKET_ROWS
