"""Unit tests for the Slack connector: checklist cases + drift and error scenarios.

HTTP is fully mocked through the injectable ``transport=`` seam with sanitized
inline JSON fixtures — no network access, no real credentials.

Timestamp strings are built at runtime from ``datetime`` values (``_ts``), so
every fixture and expectation derives from tz-aware UTC wall-clock times
rather than hand-copied epoch literals.
"""

import json
import urllib.parse
from collections.abc import Callable, Mapping
from datetime import date, datetime, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError

import pyarrow as pa
import pytest

from balt import ExtractWindow
from balt.connectors.slack import (
    SlackApiError,
    SlackConnector,
    SlackSettings,
    messages_stream_spec,
)
from balt.connectors.slack.connector import Transport
from balt.contracts import StreamSpec
from balt.testing import assert_connector_contract

UTC = timezone.utc

TOKEN = "xoxb-sanitized-test-token"
APPROVALS = "C0APPROVALS"
INCIDENTS = "C0INCIDENTS"

WINDOW = ExtractWindow(
    start=datetime(2023, 11, 14, 22, 0, tzinfo=UTC),
    end=datetime(2023, 11, 14, 23, 0, tzinfo=UTC),
    partition_column="event_date",
)


def _ts(moment: datetime, *, offset_us: int = 0) -> str:
    """Canonical Slack ``ts`` string for a moment (plus optional microseconds), exactly."""
    delta = moment - datetime(1970, 1, 1, tzinfo=UTC)
    micros = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds + offset_us
    return f"{micros // 1_000_000}.{micros % 1_000_000:06d}"


_TS_START = _ts(WINDOW.start)
_TS_BEFORE = _ts(WINDOW.start, offset_us=-1)
_TS_LATER = _ts(datetime(2023, 11, 14, 22, 30, tzinfo=UTC))
_TS_MICRO = _ts(datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=UTC))
_TS_END = _ts(WINDOW.end)
_TS_AFTER = _ts(WINDOW.end, offset_us=1)
_TS_INCIDENT_FIRST = _ts(datetime(2023, 11, 14, 22, 1, tzinfo=UTC))
_TS_INCIDENT_THREADED = _ts(datetime(2023, 11, 14, 22, 15, tzinfo=UTC))


def _message(ts: str, **fields: Any) -> dict[str, Any]:
    message: dict[str, Any] = {"type": "message", "ts": ts, "user": "U0EXAMPLE", "text": "hello"}
    message.update(fields)
    return message


# Newest-first, as Slack returns conversations.history pages. Includes messages
# at both window boundaries, past them, and a microsecond-precision timestamp.
_APPROVALS_MESSAGES = [
    _message(_TS_AFTER, text="after end"),  # ts > end → dropped
    _message(_TS_END, text="at end"),  # ts == end → dropped
    _message(_TS_LATER, text="later"),
    _message(_TS_MICRO, text="microsecond precision"),
    _message(_TS_START, text="at start"),  # ts == start → kept
    _message(_TS_BEFORE, text="before start"),  # ts < start → dropped
]
_INCIDENTS_MESSAGES = [
    _message(
        _TS_INCIDENT_THREADED,
        text="threaded",
        thread_ts=_TS_INCIDENT_THREADED,
        reply_count=2,
    ),
    _message(_TS_INCIDENT_FIRST, text="first"),
]
_MESSAGES_BY_CHANNEL = {APPROVALS: _APPROVALS_MESSAGES, INCIDENTS: _INCIDENTS_MESSAGES}


@pytest.fixture(autouse=True)
def _no_token_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_SLACK_BOT_TOKEN", raising=False)


def _page(messages: list[dict[str, Any]], next_cursor: str = "") -> bytes:
    payload: dict[str, Any] = {"ok": True, "messages": messages}
    if next_cursor:
        payload["response_metadata"] = {"next_cursor": next_cursor}
    return json.dumps(payload).encode()


class _FakeTransport:
    """Canned-page transport recording every (url, headers) request it receives."""

    def __init__(self, handler: Callable[[str, Mapping[str, str]], bytes]) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._handler = handler

    def __call__(self, url: str, headers: Mapping[str, str]) -> bytes:
        self.calls.append((url, dict(headers)))
        return self._handler(url, headers)


def _by_channel(messages_by_channel: dict[str, list[dict[str, Any]]]) -> _FakeTransport:
    """Route each request to canned pages for the URL's channel parameter."""

    def handle(url: str, headers: Mapping[str, str]) -> bytes:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        channel = params["channel"][0]
        return _page(messages_by_channel.get(channel, []))

    return _FakeTransport(handle)


def _connector(
    transport: Transport | None = None,
    *,
    token: str | None = TOKEN,
    channels: dict[str, str] | None = None,
) -> SlackConnector:
    bound = channels if channels is not None else {"approvals": APPROVALS, "incidents": INCIDENTS}
    return SlackConnector(
        channels=bound,
        token=token,
        transport=transport if transport is not None else _by_channel(_MESSAGES_BY_CHANNEL),
    )


def _rows(connector: SlackConnector, stream: str) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, WINDOW) for row in batch.to_pylist()]


# --- configuration (1.2) ----------------------------------------------------


def test_env_token_used_when_constructor_omits_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SLACK_BOT_TOKEN", "xoxb-env-token")
    transport = _by_channel(_MESSAGES_BY_CHANNEL)
    counts = assert_connector_contract(_connector(transport, token=None), WINDOW)
    assert counts == {"approvals": 3, "incidents": 2}
    assert transport.calls[0][1]["Authorization"] == "Bearer xoxb-env-token"


def test_constructor_token_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SLACK_BOT_TOKEN", "xoxb-env-token")
    transport = _by_channel(_MESSAGES_BY_CHANNEL)
    list(_connector(transport).extract("approvals", WINDOW))
    assert transport.calls[0][1]["Authorization"] == f"Bearer {TOKEN}"


def test_missing_token_names_environment_variable() -> None:
    transport = _by_channel({})
    connector = _connector(transport, token=None)
    with pytest.raises(ValueError, match="BALT_SLACK_BOT_TOKEN"):
        connector.extract("approvals", WINDOW)
    assert transport.calls == []  # failed before any request


def test_unknown_stream_lists_configured_names() -> None:
    connector = _connector()
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("nope", WINDOW)
    assert "approvals" in str(excinfo.value)
    assert "incidents" in str(excinfo.value)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SLACK_BOT_TOKEN", "xoxb-settings-token")
    settings = SlackSettings()  # no connector, no other arguments
    assert settings.bot_token == "xoxb-settings-token"
    description = SlackSettings.model_fields["bot_token"].description
    assert description is not None
    assert "BALT_SLACK_BOT_TOKEN" in description


# --- request construction (2.1) ---------------------------------------------


def test_request_url_carries_auth_and_boundary_parameters() -> None:
    transport = _by_channel(_MESSAGES_BY_CHANNEL)
    list(_connector(transport).extract("approvals", WINDOW))
    url, headers = transport.calls[0]
    # Expectations computed independently via the stdlib float timestamp path.
    oldest = f"{WINDOW.start.timestamp():.6f}"
    latest = f"{WINDOW.end.timestamp():.6f}"
    assert url == (
        "https://slack.com/api/conversations.history"
        f"?channel={APPROVALS}&oldest={oldest}&latest={latest}"
        "&inclusive=true&limit=200"
    )
    assert headers["Authorization"] == f"Bearer {TOKEN}"


# --- window semantics (2.2) -------------------------------------------------


def test_boundary_messages_kept_and_dropped() -> None:
    # The fixture page arrives newest-first; emission must be ascending.
    rows = _rows(_connector(channels={"approvals": APPROVALS}), "approvals")
    assert [row["ts"] for row in rows] == [_TS_START, _TS_MICRO, _TS_LATER]
    assert [row["text"] for row in rows] == ["at start", "microsecond precision", "later"]


def test_multi_cursor_pagination_emits_every_message() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> bytes:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if "cursor" not in params:
            return _page([_message(_TS_MICRO, text="newer")], next_cursor="cur-1")
        assert params["cursor"] == ["cur-1"]
        return _page([_message(_TS_START, text="older")])

    transport = _FakeTransport(handle)
    rows = _rows(_connector(transport, channels={"approvals": APPROVALS}), "approvals")
    assert [row["text"] for row in rows] == ["older", "newer"]  # ascending across pages
    assert len(transport.calls) == 2


def test_batches_are_capped_at_ten_thousand_rows() -> None:
    messages = [
        _message(_ts(WINDOW.start, offset_us=micro), text=f"m{micro}") for micro in range(10_001)
    ]
    transport = _FakeTransport(lambda url, headers: _page(messages))
    connector = _connector(transport, channels={"approvals": APPROVALS})
    batches = list(connector.extract("approvals", WINDOW))
    assert [batch.num_rows for batch in batches] == [10_000, 1]
    spec = messages_stream_spec("approvals")
    assert all(batch.schema.equals(spec.schema, check_metadata=False) for batch in batches)


def test_missing_declared_field_raises_with_zero_batches() -> None:
    message = {"type": "message", "ts": _TS_MICRO, "user": "U0EXAMPLE"}  # no "text"
    transport = _FakeTransport(lambda url, headers: _page([message]))
    connector = _connector(transport, channels={"approvals": APPROVALS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'text'") as excinfo:
        for batch in connector.extract("approvals", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "approvals" in str(excinfo.value)


# --- timestamp precision (2.3) ----------------------------------------------


def test_ts_round_trips_to_microsecond_utc_timestamp() -> None:
    rows = _rows(_connector(channels={"approvals": APPROVALS}), "approvals")
    micro = next(row for row in rows if row["text"] == "microsecond precision")
    assert micro["ts"] == _TS_MICRO  # raw string preserved verbatim
    assert _TS_MICRO.endswith(".123456")  # microsecond precision survives formatting
    assert micro["ts_utc"] == datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=UTC)
    assert micro["event_date"] == date(2023, 11, 14)


# --- failure translation (3.1) ----------------------------------------------


@pytest.mark.parametrize(
    "code", ["invalid_auth", "channel_not_found", "missing_scope", "rate_limited"]
)
def test_ok_false_raises_with_slack_error_code(code: str) -> None:
    body = json.dumps({"ok": False, "error": code}).encode()
    transport = _FakeTransport(lambda url, headers: body)
    connector = _connector(transport, channels={"approvals": APPROVALS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(SlackApiError, match=code) as excinfo:
        for batch in connector.extract("approvals", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert code in str(excinfo.value)


def test_http_failure_raises_connection_error_with_context() -> None:
    def handle(url: str, headers: Mapping[str, str]) -> bytes:
        raise HTTPError(url, 429, "Too Many Requests", Message(), None)

    transport = _FakeTransport(handle)
    connector = _connector(transport, channels={"approvals": APPROVALS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="conversations.history"):
        for batch in connector.extract("approvals", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: b"<html>bad gateway</html>")
    connector = _connector(transport, channels={"approvals": APPROVALS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="malformed payload"):
        for batch in connector.extract("approvals", WINDOW):
            emitted.append(batch)
    assert emitted == []


def test_non_object_payload_raises_parse_error() -> None:
    transport = _FakeTransport(lambda url, headers: b"[1, 2, 3]")
    connector = _connector(transport, channels={"approvals": APPROVALS})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="expected a JSON object"):
        for batch in connector.extract("approvals", WINDOW):
            emitted.append(batch)
    assert emitted == []


# --- contract acceptance (4.1-4.3) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"approvals": 3, "incidents": 2}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector(_by_channel({}))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"approvals": 0, "incidents": 0}
    batches = list(connector.extract("approvals", WINDOW))
    assert batches == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    connector = _connector()
    first = [batch.to_pylist() for batch in connector.extract("approvals", WINDOW)]
    second = [batch.to_pylist() for batch in connector.extract("approvals", WINDOW)]
    assert first  # the rerun compared real rows, not two empty results
    assert first == second


# --- schema drift (4.4) -----------------------------------------------------


def test_undeclared_fields_leave_stream_unchanged() -> None:
    message = _message(
        _TS_MICRO,
        text="with extras",
        blocks=[{"type": "section"}],
        attachments=[{"fallback": "r"}],
        metadata={"event_type": "approval"},
    )
    transport = _FakeTransport(lambda url, headers: _page([message]))
    connector = _connector(transport, channels={"approvals": APPROVALS})
    batches = list(connector.extract("approvals", WINDOW))
    spec = messages_stream_spec("approvals")
    assert batches
    for batch in batches:
        assert batch.schema.equals(spec.schema, check_metadata=False)
    assert "blocks" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["text"] == "with extras"


def test_sparse_nullable_fields_emit_null() -> None:
    by_text = {row["text"]: row for row in _rows(_connector(), "incidents")}
    assert by_text["first"]["thread_ts"] is None
    assert by_text["first"]["reply_count"] is None
    assert by_text["threaded"]["thread_ts"] == _TS_INCIDENT_THREADED
    assert by_text["threaded"]["reply_count"] == 2


# --- scaffold verification (1.1) --------------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="naive", schema=pa.schema([pa.field("event_ts", pa.timestamp("us"))]))
