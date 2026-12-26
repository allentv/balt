"""Unit tests for the Gong connector: checklist cases + drift scenarios.

``GET /v2/calls`` is reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved. The
five-case checklist (populated / empty / idempotent / error / schema drift)
from AGENTS.md is joined by the window, pagination, and ordering cases from
this change's tasks.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import date, datetime, timezone
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.gong import CALLS_SPEC, GongConnector, GongSettings, TransportResponse
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

UTC = timezone.utc

BASE_URL = "https://example.api.gong.io"
ACCESS_KEY = "sanitized-gong-access-key"
ACCESS_KEY_SECRET = "sanitized-gong-access-key-secret"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)


def _basic(access_key: str, access_key_secret: str) -> str:
    return "Basic " + base64.b64encode(f"{access_key}:{access_key_secret}".encode()).decode(
        "ascii"
    )


def _call(call_id: str, started: str, **fields: Any) -> dict[str, Any]:
    """One sanitized Gong call payload; ``fields`` override the declared defaults."""
    declared: dict[str, Any] = {
        "title": f"Call {call_id}",
        "started": started,
        "scheduled": started,
        "duration": 460,
        "primaryUserId": "234599484848423",
        "direction": "Inbound",
        "system": "Zoom",
        "scope": "External",
        "media": "Video",
        "language": "eng",
        "workspaceId": "623457276584334",
    }
    declared.update(fields)
    return {"id": call_id, **declared}


def _page(
    calls: list[dict[str, Any]], *, cursor: str | None = None
) -> TransportResponse:
    records: dict[str, Any] = {"totalRecords": len(calls)}
    if cursor is not None:
        records["cursor"] = cursor
    payload = {"requestId": "req-0000000000000001", "records": records, "calls": calls}
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(
    status: int,
    errors: list[str],
    *,
    request_id: str = "req-0000000000000002",
    headers: dict[str, str] | None = None,
) -> TransportResponse:
    payload = {"requestId": request_id, "errors": errors}
    return TransportResponse(status=status, body=json.dumps(payload), headers=headers or {})


ROWS: list[dict[str, Any]] = [
    _call("7782342274025937001", "2026-01-01T10:30:00+00:00"),
    _call("7782342274025937002", "2026-01-01T11:30:00+00:00"),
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


def _connector(transport: _FakeTransport | None = None) -> GongConnector:
    return GongConnector(
        BASE_URL,
        ACCESS_KEY,
        ACCESS_KEY_SECRET,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_gong_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_GONG_BASE_URL",
        "BALT_GONG_ACCESS_KEY",
        "BALT_GONG_ACCESS_KEY_SECRET",
    ):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GONG_BASE_URL", "https://env.api.gong.io")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY", "env-access-key")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY_SECRET", "env-access-key-secret")
    settings = GongSettings()  # no connector arguments involved
    assert settings.base_url == "https://env.api.gong.io"
    assert settings.access_key == "env-access-key"
    assert settings.access_key_secret == "env-access-key-secret"
    for name, variable in (
        ("base_url", "BALT_GONG_BASE_URL"),
        ("access_key", "BALT_GONG_ACCESS_KEY"),
        ("access_key_secret", "BALT_GONG_ACCESS_KEY_SECRET"),
    ):
        description = GongSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GONG_BASE_URL", "https://env.api.gong.io")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY", "env-access-key")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY_SECRET", "env-access-key-secret")
    transport = _FakeTransport()
    list(GongConnector(transport=transport).extract("calls", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.api.gong.io"
    assert headers["Authorization"] == _basic("env-access-key", "env-access-key-secret")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GONG_BASE_URL", "https://env.api.gong.io")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY", "env-access-key")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY_SECRET", "env-access-key-secret")
    transport = _FakeTransport()
    list(
        GongConnector(
            BASE_URL, ACCESS_KEY, ACCESS_KEY_SECRET, transport=transport
        ).extract("calls", WINDOW)
    )
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "example.api.gong.io"
    assert headers["Authorization"] == _basic(ACCESS_KEY, ACCESS_KEY_SECRET)


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"access_key": ACCESS_KEY, "access_key_secret": ACCESS_KEY_SECRET}, "BALT_GONG_BASE_URL"),
        ({"base_url": BASE_URL, "access_key_secret": ACCESS_KEY_SECRET}, "BALT_GONG_ACCESS_KEY"),
        ({"base_url": BASE_URL, "access_key": ACCESS_KEY}, "BALT_GONG_ACCESS_KEY_SECRET"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = GongConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("calls", WINDOW)


# --- streams (1.3) -----------------------------------------------------------


def test_streams_declares_calls_spec() -> None:
    assert _connector().streams() == (CALLS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'calls'" in str(excinfo.value)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_url_authorization_and_boundary_parameters() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("calls", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "example.api.gong.io"
    assert parsed.path == "/v2/calls"
    query = parse_qs(parsed.query)
    assert query["fromDateTime"] == ["2026-01-01T10:00:00+00:00"]
    assert query["toDateTime"] == ["2026-01-01T12:00:00+00:00"]
    assert "cursor" not in query
    assert headers["Authorization"] == _basic(ACCESS_KEY, ACCESS_KEY_SECRET)


# --- window semantics (2.3) ---------------------------------------------------


def test_boundary_calls_kept_at_start_dropped_at_end() -> None:
    calls = [
        _call("7782342274025937001", "2026-01-01T09:59:00+00:00"),
        _call("7782342274025937002", "2026-01-01T10:00:00+00:00"),
        _call("7782342274025937003", "2026-01-01T11:59:00+00:00"),
        _call("7782342274025937004", "2026-01-01T12:00:00+00:00"),
    ]
    transport = _FakeTransport([_page(calls)])
    rows = _rows_of(_connector(transport).extract("calls", WINDOW))
    assert [row["call_id"] for row in rows] == [
        "7782342274025937002",
        "7782342274025937003",
    ]


def test_historical_window_returns_exactly_its_own_calls() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    calls = [
        _call("7782342274025937010", "2023-06-15T08:00:00+00:00"),
        _call("7782342274025937011", "2023-06-16T08:00:00+00:00"),  # outside the window
    ]
    transport = _FakeTransport([_page(calls)])
    rows = _rows_of(_connector(transport).extract("calls", window))
    assert [row["call_id"] for row in rows] == ["7782342274025937010"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["fromDateTime"] == ["2023-06-15T00:00:00+00:00"]
    assert query["toDateTime"] == ["2023-06-16T00:00:00+00:00"]


# --- pagination, ordering, batching (2.2, 2.4) --------------------------------


def test_multi_page_pagination_emits_every_call_and_repeats_window() -> None:
    page1 = [_call("7782342274025937001", "2026-01-01T10:05:00+00:00")]
    page2 = [_call("7782342274025937002", "2026-01-01T10:15:00+00:00")]
    page3 = [_call("7782342274025937003", "2026-01-01T11:45:00+00:00")]
    transport = _FakeTransport(
        [
            _page(page1, cursor="cursor-1"),
            _page(page2, cursor="cursor-2"),
            _page(page3),
        ]
    )
    rows = _rows_of(_connector(transport).extract("calls", WINDOW))
    assert [row["call_id"] for row in rows] == [
        "7782342274025937001",
        "7782342274025937002",
        "7782342274025937003",
    ]
    assert len(transport.calls) == 3
    first, second, third = (parse_qs(urlparse(call[0]).query) for call in transport.calls)
    assert "cursor" not in first
    assert second["cursor"] == ["cursor-1"]
    assert third["cursor"] == ["cursor-2"]
    for query in (first, second, third):
        assert query["fromDateTime"] == ["2026-01-01T10:00:00+00:00"]
        assert query["toDateTime"] == ["2026-01-01T12:00:00+00:00"]


def test_shuffled_page_order_emits_identical_batches() -> None:
    tie_a = _call("7782342274025937001", "2026-01-01T10:15:00+00:00")
    tie_b = _call("7782342274025937002", "2026-01-01T10:15:00+00:00")  # started tie
    late = _call("7782342274025937003", "2026-01-01T10:45:00+00:00")
    forward = _FakeTransport([_page([tie_a, tie_b], cursor="cursor-1"), _page([late])])
    shuffled = _FakeTransport([_page([late], cursor="cursor-1"), _page([tie_b, tie_a])])
    rows_forward = _rows_of(_connector(forward).extract("calls", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("calls", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["call_id"] for row in rows_forward] == [
        "7782342274025937001",
        "7782342274025937002",
        "7782342274025937003",
    ]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.gong.connector._BATCH_ROWS", 2)
    calls = [
        _call(f"778234227402593700{i}", f"2026-01-01T10:0{i}:00+00:00") for i in range(5)
    ]
    transport = _FakeTransport([_page(calls)])
    batches = list(_connector(transport).extract("calls", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(CALLS_SPEC.schema, check_metadata=False)


# --- timestamp derivation (2.5) -----------------------------------------------


def test_timestamps_derived_from_offset_iso8601() -> None:
    window = ExtractWindow(
        start=datetime(2018, 2, 17, tzinfo=UTC),
        end=datetime(2018, 2, 18, tzinfo=UTC),
    )
    call = _call(
        "7782342274025937895",
        "2018-02-17T10:30:00+00:00",
        scheduled="2018-02-17T10:00:00+00:00",
    )
    batches = list(_connector(_FakeTransport([_page([call])])).extract("calls", window))
    assert len(batches) == 1
    assert batches[0].schema.field("started").type == pa.timestamp("us", tz="UTC")
    assert batches[0].schema.field("scheduled").type == pa.timestamp("us", tz="UTC")
    row = batches[0].to_pylist()[0]
    assert row["started"] == datetime(2018, 2, 17, 10, 30, tzinfo=UTC)
    assert row["scheduled"] == datetime(2018, 2, 17, 10, 0, tzinfo=UTC)
    assert row["event_date"] == date(2018, 2, 17)


# --- schema drift and projection (2.4, 4.5) -----------------------------------


def test_declared_missing_field_raises_with_zero_batches() -> None:
    call = _call("7782342274025937001", "2026-01-01T10:30:00+00:00")
    del call["duration"]
    transport = _FakeTransport([_page([call])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="duration_seconds") as excinfo:
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    assert "'calls'" in str(excinfo.value)
    assert emitted == []


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    call = _call("7782342274025937001", "2026-01-01T10:30:00+00:00")
    call["url"] = "https://app.gong.io/call?id=7782342274025937001"
    call["sdrDisposition"] = "Got the gatekeeper"
    call["clientUniqueId"] = "7JEHFRGXDDZFEW2FC4U"
    call["customData"] = "Conference Call"
    call["meetingUrl"] = "https://zoom.us/j/123"
    call["isPrivate"] = False
    transport = _FakeTransport([_page([call])])
    batches = list(_connector(transport).extract("calls", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(CALLS_SPEC.schema, check_metadata=False)
    for name in ("url", "sdrDisposition", "clientUniqueId", "customData", "meetingUrl"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    full = _call("7782342274025937001", "2026-01-01T10:30:00+00:00")
    unscheduled = _call("7782342274025937002", "2026-01-01T10:45:00+00:00")
    del unscheduled["scheduled"]
    untitled = _call("7782342274025937003", "2026-01-01T11:00:00+00:00", title=None)
    transport = _FakeTransport([_page([full, unscheduled, untitled])])
    rows = _rows_of(_connector(transport).extract("calls", WINDOW))
    assert rows[0]["scheduled"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[1]["scheduled"] is None
    assert rows[2]["title"] is None


# --- empty window (2.6, 4.2) --------------------------------------------------


def test_empty_window_200_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport always answers an empty 200 page
    spec = connector.streams()[0]
    assert list(connector.extract("calls", WINDOW)) == []
    table = to_table(spec, connector.extract("calls", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"calls": 0}


def test_empty_window_404_completes_with_zero_batches() -> None:
    not_found = _error(404, ["No calls match the request."], request_id="req-404-empty")
    transport = _FakeTransport([not_found, not_found, not_found])
    connector = _connector(transport)
    assert list(connector.extract("calls", WINDOW)) == []
    spec = connector.streams()[0]
    table = to_table(spec, connector.extract("calls", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"calls": 0}


# --- failure translation (3.1, 4.4) --------------------------------------------


@pytest.mark.parametrize(
    ("errors", "needle"),
    [
        (["Parameter 'fromDateTime' has an invalid format."], "fromDateTime"),
        (
            ["cursor isn't valid or has expired. To start over, send the request without cursor."],
            "cursor",
        ),
    ],
)
def test_400_raises_with_status_endpoint_and_context(
    errors: list[str], needle: str
) -> None:
    transport = _FakeTransport([_error(400, errors, request_id="req-400-badrequest")])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    message = str(excinfo.value)
    assert "400" in message
    assert "/v2/calls" in message
    assert needle in message
    assert "req-400-badrequest" in message
    assert emitted == []  # a failed page emits nothing


def test_401_raises_permission_error_with_status_and_context() -> None:
    transport = _FakeTransport(
        [
            _error(
                401,
                ["The access token doesn't have the scope api:calls:read:basic."],
                request_id="req-401-unauthorized",
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "/v2/calls" in message
    assert "BALT_GONG_ACCESS_KEY" in message
    assert "api:calls:read:basic" in message
    assert "req-401-unauthorized" in message
    assert emitted == []


def test_429_reports_retry_after_without_auto_retry() -> None:
    transport = _FakeTransport(
        [
            _error(
                429,
                ["The company sent more requests than its rate limit allows."],
                request_id="req-429-toomany",
                headers={"Retry-After": "30"},
            )
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    message = str(excinfo.value)
    assert "429" in message
    assert "/v2/calls" in message
    assert "Retry-After" in message
    assert "30" in message
    assert "req-429-toomany" in message
    assert emitted == []
    assert len(transport.calls) == 1  # no automatic retry


def test_500_raises_with_status_endpoint_and_context() -> None:
    transport = _FakeTransport(
        [_error(500, ["Unexpected error. Try again."], request_id="req-500-servererror")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "/v2/calls" in message
    assert "Unexpected error. Try again." in message
    assert "req-500-servererror" in message
    assert emitted == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("calls", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    "body",
    [
        "<html>not json</html>",
        '["not", "an", "object"]',
        '{"calls": "not a list"}',
    ],
)
def test_malformed_payload_raises_value_error_without_batches(body: str) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="JSON"):
        emitted.extend(_connector(transport).extract("calls", WINDOW))
    assert emitted == []


# --- contract acceptance (4.1, 4.3) --------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport([_page(ROWS), _page(ROWS)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"calls": len(ROWS)}
    rows = _rows_of(_connector(transport).extract("calls", WINDOW))
    assert len(rows) == 2
    assert rows[0]["call_id"] == "7782342274025937001"
    assert rows[0]["started"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


def test_idempotent_rerun_emits_identical_batches() -> None:
    transport = _FakeTransport([_page(ROWS), _page(ROWS)])
    connector = _connector(transport)
    first = _rows_of(connector.extract("calls", WINDOW))
    second = _rows_of(connector.extract("calls", WINDOW))
    assert first == second
    assert [row["call_id"] for row in first] == [
        "7782342274025937001",
        "7782342274025937002",
    ]
