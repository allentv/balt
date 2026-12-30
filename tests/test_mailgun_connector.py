"""Unit tests for the Mailgun connector: checklist cases + drift scenarios.

The Events and Messages endpoints are reached only through the injectable
transport seam, so every response is a sanitized inline fixture and no
network is involved. The five-case checklist (populated / empty / idempotent
/ error / schema drift) from AGENTS.md is joined by the window, pagination,
projection, and ordering cases from this change's tasks.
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

from balt.connectors.mailgun import (
    EVENTS_SPEC,
    MESSAGES_SPEC,
    MailgunAPIError,
    MailgunConnector,
    MailgunSettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

API_KEY = "sanitized-mailgun-api-key"
DOMAIN = "example.com"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

# Whole-second window bounds as epoch seconds (2026-01-01T10:00Z / T12:00Z).
BEGIN = 1767261600
END = 1767268800


def _basic() -> str:
    return "Basic " + base64.b64encode(f"api:{API_KEY}".encode()).decode("ascii")


def _epoch_at(hour: int, minute: int = 0, second: int = 0, microsecond: int = 0) -> float:
    """Fractional epoch seconds for 2026-01-01 ``hour:minute:second`` UTC."""
    return datetime(2026, 1, 1, hour, minute, second, microsecond, tzinfo=UTC).timestamp()


def _event(event_id: str, timestamp: float, **fields: Any) -> dict[str, Any]:
    """One sanitized Mailgun event payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "event": "delivered",
        "timestamp": timestamp,
        "recipient": "recipient@example.com",
        "message": {
            "headers": {
                "from": "Sender <sender@example.com>",
                "subject": f"Subject {event_id}",
            }
        },
        "severity": "info",
        "tags": ["welcome"],
    }
    declared.update(fields)
    return {"id": event_id, **declared}


def _message(msg_id: str, timestamp: float, **fields: Any) -> dict[str, Any]:
    """One sanitized Mailgun stored-message payload."""
    declared: dict[str, Any] = {
        "event": "accepted",
        "timestamp": timestamp,
        "recipient": "recipient@example.com",
        "message": {
            "headers": {
                "from": "Sender <sender@example.com>",
                "subject": f"Subject {msg_id}",
            }
        },
        "method": "HTTP API",
        "severity": "info",
        "storage": {"url": f"https://storage.example.test/{msg_id}"},
    }
    declared.update(fields)
    return {"id": msg_id, **declared}


def _page(items: list[dict[str, Any]], *, next_url: str | None = None) -> TransportResponse:
    """One 200 ``items`` page; ``next_url`` adds the ``paging.next`` cursor."""
    payload: dict[str, Any] = {"items": items}
    if next_url is not None:
        payload["paging"] = {"next": next_url}
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(status: int, message: str) -> TransportResponse:
    return TransportResponse(status=status, body=json.dumps({"message": message}))


EVENTS_ROWS: list[dict[str, Any]] = [
    _event("ev-0001", _epoch_at(10, 30)),
    _event("ev-0002", _epoch_at(11, 30)),
]

MESSAGES_ROWS: list[dict[str, Any]] = [
    _message("msg-0001", _epoch_at(10, 30)),
    _message("msg-0002", _epoch_at(11, 30)),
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
            return _page([])
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> MailgunConnector:
    return MailgunConnector(
        API_KEY,
        DOMAIN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_mailgun_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_MAILGUN_API_KEY", "BALT_MAILGUN_DOMAIN", "BALT_MAILGUN_API_BASE"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MAILGUN_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_MAILGUN_DOMAIN", "env.example.com")
    monkeypatch.setenv("BALT_MAILGUN_API_BASE", "https://api.eu.mailgun.net")
    settings = MailgunSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    assert settings.domain == "env.example.com"
    assert settings.api_base == "https://api.eu.mailgun.net"
    for name, variable in (
        ("api_key", "BALT_MAILGUN_API_KEY"),
        ("domain", "BALT_MAILGUN_DOMAIN"),
        ("api_base", "BALT_MAILGUN_API_BASE"),
    ):
        description = MailgunSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MAILGUN_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_MAILGUN_DOMAIN", "env.example.com")
    monkeypatch.setenv("BALT_MAILGUN_API_BASE", "https://env.api.mailgun.net")
    transport = _FakeTransport()
    list(MailgunConnector(transport=transport).extract("events", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.netloc == "env.api.mailgun.net"
    assert parsed.path == "/v3/env.example.com/events"
    assert headers["Authorization"] == "Basic " + base64.b64encode(
        b"api:env-api-key"
    ).decode("ascii")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MAILGUN_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_MAILGUN_DOMAIN", "env.example.com")
    monkeypatch.setenv("BALT_MAILGUN_API_BASE", "https://env.api.mailgun.net")
    transport = _FakeTransport()
    connector = MailgunConnector(
        API_KEY, DOMAIN, "https://api.mailgun.net", transport=transport
    )
    list(connector.extract("events", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.netloc == "api.mailgun.net"  # constructor beats env api_base
    assert parsed.path == "/v3/example.com/events"  # constructor beats env domain
    assert headers["Authorization"] == _basic()  # constructor beats env api_key


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"domain": DOMAIN}, "BALT_MAILGUN_API_KEY"),
        ({"api_key": API_KEY}, "BALT_MAILGUN_DOMAIN"),
        ({}, "BALT_MAILGUN_API_KEY, BALT_MAILGUN_DOMAIN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = MailgunConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", WINDOW)


def test_eu_base_url_reaches_every_request() -> None:
    transport = _FakeTransport([_page(EVENTS_ROWS), _page(MESSAGES_ROWS)])
    connector = MailgunConnector(
        API_KEY, DOMAIN, api_base="https://api.eu.mailgun.net", transport=transport
    )
    list(connector.extract("events", WINDOW))
    list(connector.extract("messages", WINDOW))
    for url, _headers in transport.calls:
        assert urlparse(url).netloc == "api.eu.mailgun.net"


# --- streams (1.3) -----------------------------------------------------------


def test_streams_declares_events_and_messages_specs() -> None:
    assert _connector().streams() == (EVENTS_SPEC, MESSAGES_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)
    assert "'messages'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_events_transport_receives_url_auth_and_window_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("events", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "api.mailgun.net"
    assert parsed.path == "/v3/example.com/events"
    query = parse_qs(parsed.query)
    assert query["begin"] == [str(BEGIN)]
    assert query["end"] == [str(END)]
    assert query["ascending"] == ["yes"]
    assert query["limit"] == ["300"]
    assert headers["Authorization"] == _basic()
    # The key appears only in the Authorization header, never in the URL.
    assert API_KEY not in url


def test_messages_transport_receives_url_auth_and_window_bounds() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("messages", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/v3/example.com/messages"
    query = parse_qs(parsed.query)
    assert query["begin"] == [str(BEGIN)]
    assert query["end"] == [str(END)]
    assert query["limit"] == ["100"]
    assert "ascending" not in query
    assert headers["Authorization"] == _basic()
    assert API_KEY not in url


# --- window semantics (2.1, 2.3) ----------------------------------------------


def test_boundary_events_kept_at_start_dropped_at_end() -> None:
    items = [
        _event("ev-0001", _epoch_at(9, 59)),
        _event("ev-0002", _epoch_at(10)),
        _event("ev-0003", _epoch_at(11, 59)),
        _event("ev-0004", _epoch_at(12)),
    ]
    transport = _FakeTransport([_page(items)])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["ev-0002", "ev-0003"]


def test_boundary_messages_kept_at_start_dropped_at_end() -> None:
    items = [
        _message("msg-0001", _epoch_at(9, 59)),
        _message("msg-0002", _epoch_at(10)),
        _message("msg-0003", _epoch_at(11, 59)),
        _message("msg-0004", _epoch_at(12)),
    ]
    transport = _FakeTransport([_page(items)])
    rows = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert [row["id"] for row in rows] == ["msg-0002", "msg-0003"]


def test_fractional_bounds_are_second_padded_and_re_narrowed() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 11, 59, 59, 500000, tzinfo=UTC),
    )
    items = [
        _event("ev-0001", BEGIN + 0.4),  # before window start: dropped
        _event("ev-0002", BEGIN + 0.5),  # window start: kept
        _event("ev-0003", END - 0.4),  # window end: dropped (half-open)
        _event("ev-0004", END - 0.6),  # kept
    ]
    transport = _FakeTransport([_page(items)])
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["id"] for row in rows] == ["ev-0002", "ev-0004"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["begin"] == [str(BEGIN)]  # floor to the whole second
    assert query["end"] == [str(END)]  # ceil to the whole second


def test_historical_window_returns_exactly_its_own_records() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    items = [
        _event("ev-0001", datetime(2023, 6, 15, 8, tzinfo=UTC).timestamp()),
        _event("ev-0002", datetime(2023, 6, 16, 8, tzinfo=UTC).timestamp()),  # outside
    ]
    transport = _FakeTransport([_page(items)])
    rows = _rows_of(_connector(transport).extract("events", window))
    assert [row["id"] for row in rows] == ["ev-0001"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["begin"] == [str(int(datetime(2023, 6, 15, tzinfo=UTC).timestamp()))]
    assert query["end"] == [str(int(datetime(2023, 6, 16, tzinfo=UTC).timestamp()))]


# --- pagination, ordering, batching (2.2) -------------------------------------


def test_events_multi_page_pagination_follows_next_verbatim() -> None:
    page1 = [_event("ev-0001", _epoch_at(10, 5))]
    page2 = [_event("ev-0002", _epoch_at(10, 15))]
    page3 = [_event("ev-0003", _epoch_at(11, 45))]
    next1 = "https://api.mailgun.net/v3/example.com/events?page=cursor-1"
    next2 = "https://api.mailgun.net/v3/example.com/events?page=cursor-2&filter=tag"
    transport = _FakeTransport(
        [_page(page1, next_url=next1), _page(page2, next_url=next2), _page(page3)]
    )
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["ev-0001", "ev-0002", "ev-0003"]
    assert len(transport.calls) == 3
    assert transport.calls[1][0] == next1  # issued verbatim, not re-encoded
    assert transport.calls[2][0] == next2
    first = parse_qs(urlparse(transport.calls[0][0]).query)
    assert first["begin"] == [str(BEGIN)]
    assert first["end"] == [str(END)]


def test_messages_multi_page_pagination_follows_next_verbatim() -> None:
    page1 = [_message("msg-0001", _epoch_at(10, 5))]
    page2 = [_message("msg-0002", _epoch_at(11, 45))]
    next1 = "https://api.mailgun.net/v3/example.com/messages?page=cursor-1"
    transport = _FakeTransport([_page(page1, next_url=next1), _page(page2)])
    rows = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert [row["id"] for row in rows] == ["msg-0001", "msg-0002"]
    assert len(transport.calls) == 2
    assert transport.calls[1][0] == next1


def test_repeated_next_url_stops_pagination() -> None:
    repeated = "https://api.mailgun.net/v3/example.com/events?page=cursor-1"
    transport = _FakeTransport(
        [
            _page([_event("ev-0001", _epoch_at(10, 5))], next_url=repeated),
            _page([_event("ev-0002", _epoch_at(10, 15))], next_url=repeated),
        ]
    )
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert [row["id"] for row in rows] == ["ev-0001", "ev-0002"]
    assert len(transport.calls) == 2  # never loops on the repeated URL


def test_shuffled_page_order_emits_identical_batches() -> None:
    tie_a = _event("ev-0001", _epoch_at(10, 15))
    tie_b = _event("ev-0002", _epoch_at(10, 15))  # timestamp tie
    late = _event("ev-0003", _epoch_at(10, 45))
    forward = _FakeTransport([_page([tie_a, tie_b], next_url="next-1"), _page([late])])
    shuffled = _FakeTransport([_page([late], next_url="next-1"), _page([tie_b, tie_a])])
    rows_forward = _rows_of(_connector(forward).extract("events", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("events", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["id"] for row in rows_forward] == ["ev-0001", "ev-0002", "ev-0003"]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.mailgun.connector._BATCH_ROWS", 2)
    items = [_event(f"ev-000{i}", _epoch_at(10, i)) for i in range(5)]
    transport = _FakeTransport([_page(items)])
    batches = list(_connector(transport).extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(EVENTS_SPEC.schema, check_metadata=False)


# --- timestamp derivation (2.3) -----------------------------------------------


def test_fractional_epoch_timestamp_round_trips_exactly() -> None:
    window = ExtractWindow(
        start=datetime(2018, 6, 22, tzinfo=UTC),
        end=datetime(2018, 6, 23, tzinfo=UTC),
    )
    item = _event("ev-0001", 1529692198.641821)
    batches = list(_connector(_FakeTransport([_page([item])])).extract("events", window))
    assert len(batches) == 1
    assert batches[0].schema.field("timestamp").type == pa.timestamp("us", tz="UTC")
    row = batches[0].to_pylist()[0]
    assert row["timestamp"] == datetime(2018, 6, 22, 18, 29, 58, 641821, tzinfo=UTC)
    assert row["event_date"] == date(2018, 6, 22)


# --- projection and schema drift (2.2, 4.5) -----------------------------------


def test_nested_headers_and_tags_project_onto_declared_columns() -> None:
    transport = _FakeTransport([_page(EVENTS_ROWS)])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert rows[0]["from_address"] == "Sender <sender@example.com>"
    assert rows[0]["subject"] == "Subject ev-0001"
    assert rows[0]["tags"] == '["welcome"]'
    assert rows[0]["severity"] == "info"


def test_messages_project_storage_url_and_headers() -> None:
    transport = _FakeTransport([_page(MESSAGES_ROWS)])
    rows = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert rows[0]["from_address"] == "Sender <sender@example.com>"
    assert rows[0]["subject"] == "Subject msg-0001"
    assert rows[0]["storage_url"] == "https://storage.example.test/msg-0001"
    assert rows[0]["method"] == "HTTP API"


def test_declared_missing_field_raises_with_zero_batches() -> None:
    items = [_event("ev-0001", _epoch_at(10, 30))]
    del items[0]["recipient"]
    transport = _FakeTransport([_page(items)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="recipient") as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert "'events'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    item = _event("ev-0001", _epoch_at(10, 30))
    item["flags"] = ["delivered"]
    item["log-level"] = "info"
    item["ip"] = "192.0.2.1"
    item["user-variables"] = {"campaign": "welcome"}
    transport = _FakeTransport([_page([item])])
    batches = list(_connector(transport).extract("events", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(EVENTS_SPEC.schema, check_metadata=False)
    for name in ("flags", "log-level", "ip", "user-variables"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    full = _event("ev-0001", _epoch_at(10, 30))
    no_severity = _event("ev-0002", _epoch_at(10, 45))
    del no_severity["severity"]  # only failures carry severity
    no_subject = _event("ev-0003", _epoch_at(11, 0))
    del no_subject["message"]["headers"]["subject"]
    transport = _FakeTransport([_page([full, no_severity, no_subject])])
    rows = _rows_of(_connector(transport).extract("events", WINDOW))
    assert rows[0]["severity"] == "info"
    assert rows[1]["severity"] is None
    assert rows[2]["subject"] is None


# --- empty window (2.6, 4.2) --------------------------------------------------


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport always answers an empty 200 page
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0, "messages": 0}


# --- failure translation (3.1) ------------------------------------------------


def test_401_raises_api_error_with_status_endpoint_and_message() -> None:
    transport = _FakeTransport(
        [_error(401, "Invalid private key: key-00000000")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(MailgunAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "/v3/example.com/events" in message
    assert "Invalid private key: key-00000000" in message
    assert "BALT_MAILGUN_API_KEY" in message
    assert emitted == []  # a failed extract emits nothing


def test_404_unknown_domain_raises_api_error_with_message() -> None:
    transport = _FakeTransport([_error(404, "Domain not found")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(MailgunAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("messages", WINDOW))
    message = str(excinfo.value)
    assert "404" in message
    assert "/v3/example.com/messages" in message
    assert "Domain not found" in message
    assert emitted == []


def test_500_raises_api_error_with_status_and_context() -> None:
    transport = _FakeTransport([_error(500, "Internal server error")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(MailgunAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "/v3/example.com/events" in message
    assert "Internal server error" in message
    assert emitted == []


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="mailgun connection failed") as excinfo:
        list(_connector(transport).extract("events", WINDOW))
    assert "timed out" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    "body",
    [
        "<html>not json</html>",
        '["not", "an", "object"]',
        '{"items": "not a list"}',
        '{"paging": {"next": null}}',
    ],
)
def test_4_error_handling_malformed_payload_raises_without_batches(body: str) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


# --- contract acceptance (4.1, 4.3) --------------------------------------------


def test_1_populated_window_matches_spec() -> None:
    transport = _FakeTransport([_page(EVENTS_ROWS), _page(MESSAGES_ROWS)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": len(EVENTS_ROWS), "messages": len(MESSAGES_ROWS)}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    transport = _FakeTransport(
        [
            _page(EVENTS_ROWS),
            _page(list(reversed(EVENTS_ROWS))),
            _page(MESSAGES_ROWS),
            _page(list(reversed(MESSAGES_ROWS))),
        ]
    )
    connector = _connector(transport)
    first = _rows_of(connector.extract("events", WINDOW))
    second = _rows_of(connector.extract("events", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == ["ev-0001", "ev-0002"]
    messages_first = _rows_of(connector.extract("messages", WINDOW))
    messages_second = _rows_of(connector.extract("messages", WINDOW))
    assert messages_first == messages_second


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    items = [_event("ev-0001", _epoch_at(10, 30)), _event("ev-0002", _epoch_at(11, 30))]
    for item in items:
        del item["message"]  # declared from_address/subject vanish from the response
    transport = _FakeTransport([_page(items)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("events", WINDOW))
    message = str(excinfo.value)
    assert "'events'" in message
    assert "from_address" in message
    assert emitted == []
