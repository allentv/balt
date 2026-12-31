"""Unit tests for the Cursor connector: AGENTS.md's five mandated cases.

HTTP is reached only through the injectable ``transport`` seam, so every
response is a sanitized inline fixture and no network is involved. Beyond
the five mandated cases (populated window, empty window, idempotent rerun,
error handling, schema drift) this covers request construction for both
streams, half-open boundary filtering, 30-day range chunking, pagination
termination modes, the Basic auth header, constructor-over-env precedence,
canonical ``event_data`` serialization, and batch flushing.
"""

import base64
import io
import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from email.message import Message
from typing import Any
from urllib.parse import unquote

import pyarrow as pa
import pytest

from balt.connectors.cursor import (
    AUDIT_LOGS_SPEC,
    DAILY_USAGE_SPEC,
    CursorAPIError,
    CursorConnector,
    CursorSettings,
    Transport,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

API_KEY = "crsr_sanitized_test_key"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_AUDIT_URL = "https://api.cursor.com/teams/audit-logs"
_USAGE_URL = "https://api.cursor.com/teams/daily-usage-data"


def _audit_event(event_id: str, ts: datetime, **overrides: Any) -> dict[str, Any]:
    """One audit event as ``GET /teams/audit-logs`` returns it."""
    event: dict[str, Any] = {
        "event_id": event_id,
        "timestamp": ts.isoformat().replace("+00:00", "Z"),
        "user_email": "member@example.com",
        "event_type": "member.invite",
        "application_type": "web",
        "ip_address": "203.0.113.7",
        "event_data": {"role": "member", "invite": {"accepted": True}},
        "request_id": "undeclared-dropped",  # not in AUDIT_LOGS_SCHEMA
    }
    event.update(overrides)
    return event


def _usage_row(ts: datetime, **overrides: Any) -> dict[str, Any]:
    """One member-day row as ``POST /teams/daily-usage-data`` returns it."""
    row: dict[str, Any] = {
        "userId": 42,
        "email": "member@example.com",
        "isActive": True,
        "date": int(ts.timestamp() * 1000),
        "day": ts.date().isoformat(),
        "totalLinesAdded": 10,
        "totalAccepts": 5,
        "composerRequests": 1,
        "chatRequests": 2,
        "agentRequests": 3,
        "cmdkUsages": 0,
        "subscriptionIncludedReqs": 0,
        "apiKeyReqs": 0,
        "usageBasedReqs": 0,
        "bugbotUsages": 0,
        "mostUsedModel": "gpt-5",
        "applyMostUsedExtension": None,
        "tabMostUsedExtension": "cursor-tabs",
        "clientVersion": "1.7.0",
        "extraField": "undeclared-dropped",  # not in DAILY_USAGE_SCHEMA
    }
    row.update(overrides)
    return row


def _audit_response(
    events: list[dict[str, Any]], *, has_next: bool, page: int = 1, page_size: int = 500
) -> bytes:
    return json.dumps(
        {
            "events": events,
            "pagination": {
                "page": page,
                "pageSize": page_size,
                "totalCount": len(events),
                "totalPages": 1,
                "hasNextPage": has_next,
                "hasPreviousPage": page > 1,
            },
        }
    ).encode()


def _usage_response(
    rows: list[dict[str, Any]], *, has_next: bool, page: int = 1, page_size: int = 1000
) -> bytes:
    return json.dumps(
        {
            "data": rows,
            "pagination": {
                "page": page,
                "pageSize": page_size,
                "totalUsers": len(rows),
                "totalPages": 1,
                "hasNextPage": has_next,
                "hasPreviousPage": page > 1,
            },
        }
    ).encode()


def _empty_response(url: str) -> bytes:
    return _audit_response([], has_next=False) if "/audit-logs" in url else _usage_response(
        [], has_next=False
    )


def _http_error(
    url: str, code: int, body: bytes = b"", headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    message = Message()
    for key, value in (headers or {}).items():
        message[key] = value
    return urllib.error.HTTPError(url, code, "error", message, io.BytesIO(body))


class FakeTransport:
    """Records every call; replays canned bodies, a custom handler, or one error."""

    def __init__(
        self,
        responses: list[bytes] | None = None,
        *,
        handler: Transport | None = None,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
        self._responses = list(responses) if responses is not None else None
        self._handler = handler
        self._error = error

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        self.calls.append((method, url, dict(headers), body))
        if self._error is not None:
            raise self._error
        if self._handler is not None:
            return self._handler(method, url, headers, body)
        if self._responses:
            return self._responses.pop(0)
        return _empty_response(url)


def _handler_for(
    audit: list[dict[str, Any]] | None = None,
    usage: list[dict[str, Any]] | None = None,
    *,
    audit_has_next: bool = False,
    usage_has_next: bool = False,
) -> Transport:
    """Serve fixed record sets for both endpoints, ignoring segment bounds."""

    def handler(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if "/audit-logs" in url:
            return _audit_response(audit or [], has_next=audit_has_next)
        return _usage_response(usage or [], has_next=usage_has_next)

    return handler


def _connector(
    transport: FakeTransport | Transport | None = None, api_key: str | None = API_KEY
) -> CursorConnector:
    return CursorConnector(
        api_key,
        transport=transport if transport is not None else FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _page_of(url: str) -> int:
    query = url.split("?", 1)[1]
    return int(dict(part.split("=", 1) for part in query.split("&"))["page"])


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_CURSOR_API_KEY", raising=False)


# --- configuration and streams ----------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CURSOR_API_KEY", "env-api-key")
    settings = CursorSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    description = CursorSettings.model_fields["api_key"].description or ""
    assert "BALT_CURSOR_API_KEY" in description


def test_env_key_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CURSOR_API_KEY", "env-api-key")
    transport = FakeTransport()
    rows = _rows_of(_connector(transport, api_key=None).extract("audit_logs", WINDOW))
    authorization = transport.calls[0][2]["Authorization"]
    decoded = base64.b64decode(authorization.removeprefix("Basic ")).decode()
    assert decoded == "env-api-key:"
    assert rows == []


def test_constructor_key_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CURSOR_API_KEY", "env-api-key")
    transport = FakeTransport()
    _connector(transport, api_key="ctor-key").extract("audit_logs", WINDOW)
    decoded = base64.b64decode(
        transport.calls[0][2]["Authorization"].removeprefix("Basic ")
    ).decode()
    assert decoded == "ctor-key:"


def test_missing_config_names_environment_variable() -> None:
    connector = _connector(FakeTransport(), api_key=None)
    with pytest.raises(ValueError, match="BALT_CURSOR_API_KEY"):
        connector.extract("audit_logs", WINDOW)


def test_streams_returns_declared_specs() -> None:
    assert _connector().streams() == (DAILY_USAGE_SPEC, AUDIT_LOGS_SPEC)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("members", WINDOW)
    assert "'audit_logs'" in str(excinfo.value)
    assert "'daily_usage'" in str(excinfo.value)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window for both streams, projected onto spec.schema."""
    transport = FakeTransport(
        handler=_handler_for(
            audit=[
                _audit_event("evt-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
                _audit_event("evt-2", datetime(2026, 1, 1, 11, 30, tzinfo=UTC)),
            ],
            usage=[
                _usage_row(datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
                _usage_row(datetime(2026, 1, 1, 11, 30, tzinfo=UTC), userId=7),
            ],
        )
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"daily_usage": 2, "audit_logs": 2}
    audit_rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    usage_rows = _rows_of(_connector(transport).extract("daily_usage", WINDOW))
    assert set(audit_rows[0]) == set(AUDIT_LOGS_SPEC.schema.names)
    assert set(usage_rows[0]) == set(DAILY_USAGE_SPEC.schema.names)
    assert audit_rows[0]["event_date"] == date(2026, 1, 1)
    assert audit_rows[0]["event_data"] == (
        '{"invite":{"accepted":true},"role":"member"}'
    )


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty pages
    assert list(connector.extract("daily_usage", WINDOW)) == []
    assert list(connector.extract("audit_logs", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"daily_usage": 0, "audit_logs": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    transport = FakeTransport(
        handler=_handler_for(
            audit=[
                _audit_event("evt-2", datetime(2026, 1, 1, 11, 30, tzinfo=UTC)),
                _audit_event("evt-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)),
            ],
            usage=[_usage_row(datetime(2026, 1, 1, 10, 30, tzinfo=UTC))],
        )
    )
    connector = _connector(transport)
    first_audit = _rows_of(connector.extract("audit_logs", WINDOW))
    second_audit = _rows_of(connector.extract("audit_logs", WINDOW))
    first_usage = _rows_of(connector.extract("daily_usage", WINDOW))
    second_usage = _rows_of(connector.extract("daily_usage", WINDOW))
    assert first_audit == second_audit
    assert first_usage == second_usage
    # deterministic (time, id) order even though the fixture arrived reversed
    assert [row["event_id"] for row in first_audit] == ["evt-1", "evt-2"]


def test_4_error_handling_missing_config() -> None:
    """Case 4a — missing config raises naming BALT_CURSOR_API_KEY, zero batches."""
    connector = _connector(FakeTransport(), api_key=None)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="BALT_CURSOR_API_KEY"):
        emitted.extend(connector.extract("daily_usage", WINDOW))
    assert emitted == []


def test_4_error_handling_rejected_key_raises_actionable_error() -> None:
    """Case 4b — HTTP 401 names the endpoint and the authentication cause."""
    url = _USAGE_URL
    transport = FakeTransport(error=_http_error(url, 401, b'{"message":"Unauthorized"}'))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(CursorAPIError, match=r"authentication failed \(status 401\)") as excinfo:
        emitted.extend(_connector(transport).extract("daily_usage", WINDOW))
    assert url in str(excinfo.value)
    assert "invalid, revoked" in str(excinfo.value)
    assert len(transport.calls) == 1  # nothing emitted, no retry
    assert emitted == []


def test_4_error_handling_rate_limit_surfaces_retry_after() -> None:
    """Case 4c — HTTP 429 surfaces Retry-After verbatim and never retries."""
    transport = FakeTransport(
        error=_http_error(
            _AUDIT_URL,
            429,
            b'{"code": "error", "message": "Rate limit exceeded"}',
            {"Retry-After": "60"},
        )
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(CursorAPIError, match=r"Retry-After: 60") as excinfo:
        emitted.extend(_connector(transport).extract("audit_logs", WINDOW))
    assert "not retried in-process" in str(excinfo.value)
    assert len(transport.calls) == 1  # no in-process retry
    assert emitted == []


def test_4_error_handling_malformed_body() -> None:
    """Case 4d — a non-JSON body raises naming the endpoint, zero batches."""
    transport = FakeTransport(responses=[b"<html>not json</html>"])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        emitted.extend(_connector(transport).extract("audit_logs", WINDOW))
    assert "/teams/audit-logs" in str(excinfo.value)
    assert emitted == []


def test_4_error_handling_unreachable_host_chains_original() -> None:
    """Case 4e — connection failures raise a chained ConnectionError."""
    original = urllib.error.URLError("connection refused")
    transport = FakeTransport(error=original)
    with pytest.raises(ConnectionError, match="api.cursor.com") as excinfo:
        _connector(transport).extract("audit_logs", WINDOW)
    assert excinfo.value.__cause__ is original


def test_5_schema_drift_extra_source_fields_leave_stream_unchanged() -> None:
    """Case 5a — undeclared source fields are dropped; the declared stream holds."""
    transport = FakeTransport(
        handler=_handler_for(
            audit=[_audit_event("evt-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))],
            usage=[_usage_row(datetime(2026, 1, 1, 10, 30, tzinfo=UTC))],
        )
    )
    connector = _connector(transport)
    audit_batch = next(iter(connector.extract("audit_logs", WINDOW)))
    usage_batch = next(iter(connector.extract("daily_usage", WINDOW)))
    assert audit_batch.schema.equals(AUDIT_LOGS_SPEC.schema, check_metadata=False)
    assert usage_batch.schema.equals(DAILY_USAGE_SPEC.schema, check_metadata=False)
    assert "request_id" not in audit_batch.schema.names
    assert "extraField" not in usage_batch.schema.names


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column absent from every record raises, zero batches."""
    event = _audit_event("evt-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))
    del event["event_data"]
    transport = FakeTransport(handler=_handler_for(audit=[event]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(
        ValueError, match=r"stream 'audit_logs': declared field 'event_data'"
    ) as excinfo:
        emitted.extend(_connector(transport).extract("audit_logs", WINDOW))
    assert "Cursor response" in str(excinfo.value)
    assert emitted == []


# --- request construction ----------------------------------------------------


def test_audit_request_construction() -> None:
    transport = FakeTransport()
    _connector(transport).extract("audit_logs", WINDOW)
    assert len(transport.calls) == 1
    method, url, headers, body = transport.calls[0]
    assert method == "GET"
    assert url.startswith(_AUDIT_URL + "?")
    query = dict(part.split("=", 1) for part in url.split("?", 1)[1].split("&"))
    assert unquote(query["startTime"]) == "2026-01-01T10:00:00Z"
    assert unquote(query["endTime"]) == "2026-01-01T12:00:00Z"
    assert query["page"] == "1"
    assert query["pageSize"] == "500"
    assert body is None
    decoded = base64.b64decode(headers["Authorization"].removeprefix("Basic ")).decode()
    assert decoded == f"{API_KEY}:"


def test_usage_request_construction() -> None:
    transport = FakeTransport()
    _connector(transport).extract("daily_usage", WINDOW)
    assert len(transport.calls) == 1
    method, url, headers, raw = transport.calls[0]
    assert method == "POST"
    assert url == _USAGE_URL
    assert headers["Content-Type"] == "application/json"
    assert raw is not None
    payload = json.loads(raw)
    assert payload["startDate"] == int(WINDOW.start.timestamp() * 1000)
    assert payload["endDate"] == int(WINDOW.end.timestamp() * 1000)
    assert payload["page"] == 1
    assert payload["pageSize"] == 1000


# --- windowing, chunking, and pagination -------------------------------------


@pytest.mark.parametrize("stream", ["daily_usage", "audit_logs"])
def test_half_open_window_boundaries(stream: str) -> None:
    instants = [
        datetime(2026, 1, 1, 9, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
        datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    ]
    if stream == "audit_logs":
        records = [_audit_event(f"evt-{i}", ts) for i, ts in enumerate(instants)]
        transport = FakeTransport(handler=_handler_for(audit=records))
        time_field, id_field = "timestamp", "event_id"
    else:
        records = [_usage_row(ts) for ts in instants]
        transport = FakeTransport(handler=_handler_for(usage=records))
        time_field, id_field = "date", "user_id"
    rows = _rows_of(_connector(transport).extract(stream, WINDOW))
    emitted = [row[time_field] for row in rows]
    assert emitted == [instants[1], instants[2]]  # 09:59 and 12:00 excluded
    assert all(
        WINDOW.start <= row[time_field] < WINDOW.end for row in rows
    )
    assert all(row[id_field] is not None for row in rows)


@pytest.mark.parametrize("stream", ["daily_usage", "audit_logs"])
def test_null_window_time_is_excluded(stream: str) -> None:
    if stream == "audit_logs":
        records = [
            _audit_event("evt-null", datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
                         timestamp=None),
            _audit_event("evt-ok", datetime(2026, 1, 1, 11, 0, tzinfo=UTC)),
        ]
        transport = FakeTransport(handler=_handler_for(audit=records))
        id_field = "event_id"
    else:
        records = [
            _usage_row(datetime(2026, 1, 1, 10, 30, tzinfo=UTC), date=None),
            _usage_row(datetime(2026, 1, 1, 11, 0, tzinfo=UTC), userId=7),
        ]
        transport = FakeTransport(handler=_handler_for(usage=records))
        id_field = "user_id"
    rows = _rows_of(_connector(transport).extract(stream, WINDOW))
    assert [row[id_field] for row in rows] == [
        "evt-ok" if stream == "audit_logs" else 7
    ]


@pytest.mark.parametrize("stream", ["daily_usage", "audit_logs"])
def test_45_day_window_splits_into_two_ordered_segments(stream: str) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(days=45)
    boundary = start + timedelta(days=30)  # start of the second segment
    inside_first = start + timedelta(days=1)
    window = ExtractWindow(start=start, end=end)
    if stream == "audit_logs":
        records = [
            _audit_event("evt-boundary", boundary),
            _audit_event("evt-first", inside_first),
        ]
        transport = FakeTransport(handler=_handler_for(audit=records))
    else:
        records = [_usage_row(boundary), _usage_row(inside_first)]
        transport = FakeTransport(handler=_handler_for(usage=records))
    rows = _rows_of(_connector(transport).extract(stream, window))
    # exactly two ordered segment requests, each ≤ 30 days, partitioning the window
    assert len(transport.calls) == 2
    if stream == "audit_logs":
        queries = [
            dict(
                part.split("=", 1)
                for part in call[1].split("?", 1)[1].split("&")
            )
            for call in transport.calls
        ]
        assert unquote(queries[0]["startTime"]) == "2026-01-01T00:00:00Z"
        assert unquote(queries[0]["endTime"]) == "2026-01-31T00:00:00Z"
        assert unquote(queries[1]["startTime"]) == "2026-01-31T00:00:00Z"
        assert unquote(queries[1]["endTime"]) == "2026-02-15T00:00:00Z"
        # the boundary record is emitted exactly once (by the second segment)
        assert sorted(row["event_id"] for row in rows) == ["evt-boundary", "evt-first"]
    else:
        first_body = json.loads(transport.calls[0][3] or b"{}")
        second_body = json.loads(transport.calls[1][3] or b"{}")
        assert first_body["startDate"] == int(start.timestamp() * 1000)
        assert first_body["endDate"] - first_body["startDate"] == 30 * 86_400_000
        assert second_body["startDate"] == first_body["endDate"]
        assert second_body["endDate"] == int(end.timestamp() * 1000)
        assert len(rows) == 2  # each record emitted exactly once
        inside = [
            row for row in rows if row["date"] == inside_first
        ]
        boundary = [
            row for row in rows if row["date"] == boundary
        ]
        assert len(inside) == 1 and len(boundary) == 1


def test_pagination_stops_on_short_page() -> None:
    transport = FakeTransport(
        handler=_handler_for(
            audit=[_audit_event("evt-1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC))],
            audit_has_next=True,  # a full-page flag cannot override a short page
        )
    )
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert len(rows) == 1
    assert len(transport.calls) == 1  # no further page requested


def test_pagination_stops_when_api_reports_no_next_page() -> None:
    full_page = [
        _audit_event(f"evt-{i:04d}", datetime(2026, 1, 1, 10, 0, tzinfo=UTC))
        for i in range(500)
    ]
    page = {"call": 0}

    def handler(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        page["call"] += 1
        if page["call"] == 1:  # a full page that reports no next page
            return _audit_response(full_page, has_next=False)
        return _audit_response(
            [_audit_event("evt-extra", datetime(2026, 1, 1, 11, 0, tzinfo=UTC))],
            has_next=False,
            page=2,
        )

    transport = FakeTransport(handler=handler)
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert len(rows) == 500  # full page + no next page: exactly one request
    assert len(transport.calls) == 1
    assert [row["event_id"] for row in rows] == [f"evt-{i:04d}" for i in range(500)]


def test_pagination_continues_while_full_page_and_has_next() -> None:
    full_page = [
        _audit_event(f"evt-{i:04d}", datetime(2026, 1, 1, 10, 0, tzinfo=UTC))
        for i in range(500)
    ]
    page = {"call": 0}

    def handler(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        page["call"] += 1
        if page["call"] == 1:
            return _audit_response(full_page, has_next=True)
        return _audit_response(
            [_audit_event("evt-tail", datetime(2026, 1, 1, 11, 0, tzinfo=UTC))],
            has_next=False,
            page=2,
        )

    transport = FakeTransport(handler=handler)
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert len(rows) == 501
    assert len(transport.calls) == 2
    assert _page_of(transport.calls[0][1]) == 1
    assert _page_of(transport.calls[1][1]) == 2
    assert rows[-1]["event_id"] == "evt-tail"


# --- determinism and batching ------------------------------------------------


def test_event_data_is_serialized_canonically() -> None:
    first = _audit_event(
        "evt-1",
        datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        event_data={"b": {"c": 2}, "a": 1},
    )
    second = _audit_event(
        "evt-2",
        datetime(2026, 1, 1, 11, 0, tzinfo=UTC),
        event_data={"a": 1, "b": {"c": 2}},  # same content, different key order
    )
    transport = FakeTransport(handler=_handler_for(audit=[first, second]))
    rows = _rows_of(_connector(transport).extract("audit_logs", WINDOW))
    assert rows[0]["event_data"] == rows[1]["event_data"]
    assert rows[0]["event_data"] == '{"a":1,"b":{"c":2}}'


def test_batches_flush_at_batch_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("balt.connectors.cursor.connector._BATCH_ROWS", 2)
    events = [
        _audit_event(f"evt-{i}", datetime(2026, 1, 1, 10, i, tzinfo=UTC))
        for i in range(5)
    ]
    transport = FakeTransport(handler=_handler_for(audit=events))
    batches = list(_connector(transport).extract("audit_logs", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(
        batch.schema.equals(AUDIT_LOGS_SPEC.schema, check_metadata=False)
        for batch in batches
    )
