"""Unit tests for the Twilio connector: AGENTS.md's five mandated cases + design scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
pages and canned ``(status, body)`` pairs, no network, no real credentials.
The fake routes each request to its resource queue, so multi-stream contract
runs replay in any extraction order.
"""

import base64
import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

import balt.connectors.twilio.connector as twilio_module
from balt.connectors.twilio import (
    MESSAGES_SPEC,
    USAGE_RECORDS_SPEC,
    TwilioApiError,
    TwilioConnector,
    TwilioSettings,
)
from balt.contracts import ExtractWindow, as_batch_reader
from balt.testing import assert_connector_contract

ACCOUNT = "AC11111111111111111111111111111111"
TOKEN = "sanitized-auth-token"
BASIC = base64.b64encode(f"{ACCOUNT}:{TOKEN}".encode()).decode()

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)


def _usage_row(day: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "category": "sms-outbound",
        "description": "SMS Messages Outbound Bindings",
        "start_date": day,
        "end_date": day,
        "count": "10",
        "price": "-1.25",
        "price_unit": "USD",
        "account_sid": ACCOUNT,
        "api_version": "2010-04-01",
        "as_of": "2026-01-04",
        "uri": "/2010-04-01/Accounts/AC.../Usage/Records/Daily.json",
    }
    record.update(overrides)
    return record


def _message_row(sent: str | None, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "sid": "SM00000000000000000000000000000001",
        "date_created": "Thu, 01 Jan 2026 00:05:00 +0000",
        "date_sent": sent,
        "updated": "Thu, 01 Jan 2026 00:10:00 +0000",
        "from": "+15550000001",
        "to": "+15550000002",
        "body": "hello from the gate",
        "status": "delivered",
        "direction": "outbound-api",
        "price": "-0.0075",
        "price_unit": "USD",
        "error_code": None,
        "error_message": None,
        "num_segments": "1",
        "num_media": "0",
        "account_sid": ACCOUNT,
        "api_version": "2010-04-01",
        "subresource_uri": "/2010-04-01/Accounts/AC.../Messages/SM.../Media.json",
    }
    record.update(overrides)
    return record


def _payload(resource: str, rows: list[dict[str, Any]], next_uri: str | None = None) -> bytes:
    """One Twilio list envelope: the resource array plus ``next_page_uri``."""
    return json.dumps({resource: rows, "next_page_uri": next_uri}).encode()


class _FakeTransport:
    """Replays canned ``(status, body)`` pages per resource and records requests."""

    def __init__(self, pages: dict[str, list[tuple[int, bytes] | Exception]]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = {name: list(queue) for name, queue in pages.items()}

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        resource = "usage" if "/Usage/Records/Daily.json" in url else "messages"
        queue = self._pages.get(resource, [])
        if not queue:
            raise AssertionError(f"unexpected twilio request: {url}")
        page = queue.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(transport: _FakeTransport) -> TwilioConnector:
    return TwilioConnector(account_sid=ACCOUNT, auth_token=TOKEN, transport=transport)


def _empty_transport() -> _FakeTransport:
    return _FakeTransport(
        {
            "usage": [(200, _payload("usage_records", []))],
            "messages": [(200, _payload("messages", []))],
        }
    )


def _rows_of(batches: Any) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _query(transport: _FakeTransport, index: int = 0) -> dict[str, list[str]]:
    return parse_qs(urlsplit(transport.requests[index]["url"]).query)


@pytest.fixture(autouse=True)
def _no_twilio_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_TWILIO_ACCOUNT_SID", "BALT_TWILIO_AUTH_TOKEN"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams (1.2) ----------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TWILIO_ACCOUNT_SID", "ACenv000000000000000000000000000000")
    monkeypatch.setenv("BALT_TWILIO_AUTH_TOKEN", "env-token")
    settings = TwilioSettings()  # no connector arguments involved
    assert settings.account_sid == "ACenv000000000000000000000000000000"
    assert settings.auth_token == "env-token"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("account_sid", "BALT_TWILIO_ACCOUNT_SID"),
        ("auth_token", "BALT_TWILIO_AUTH_TOKEN"),
    ):
        description = TwilioSettings.model_fields[field_name].description
        assert description is not None
        assert env_var in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TWILIO_ACCOUNT_SID", "ACenv000000000000000000000000000000")
    monkeypatch.setenv("BALT_TWILIO_AUTH_TOKEN", "env-token")
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", []))]})
    list(TwilioConnector(transport=transport).extract("usage_records", WINDOW))
    request = transport.requests[0]
    expected = base64.b64encode(b"ACenv000000000000000000000000000000:env-token").decode()
    assert request["headers"]["Authorization"] == f"Basic {expected}"
    assert request["url"].startswith(
        "https://api.twilio.com/2010-04-01/Accounts/ACenv000000000000000000000000000000/"
        "Usage/Records/Daily.json?"
    )


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_TWILIO_ACCOUNT_SID", "ACenv000000000000000000000000000000")
    monkeypatch.setenv("BALT_TWILIO_AUTH_TOKEN", "env-token")
    transport = _FakeTransport({"messages": [(200, _payload("messages", []))]})
    connector = TwilioConnector(account_sid=ACCOUNT, auth_token=TOKEN, transport=transport)
    list(connector.extract("messages", WINDOW))
    request = transport.requests[0]
    assert request["headers"]["Authorization"] == f"Basic {BASIC}"
    assert request["url"].startswith(
        f"https://api.twilio.com/2010-04-01/Accounts/{ACCOUNT}/Messages.json?"
    )


def test_missing_account_sid_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_TWILIO_ACCOUNT_SID"):
        TwilioConnector(auth_token=TOKEN, transport=_FakeTransport({})).extract(
            "usage_records", WINDOW
        )


def test_missing_auth_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_TWILIO_AUTH_TOKEN"):
        TwilioConnector(account_sid=ACCOUNT, transport=_FakeTransport({})).extract(
            "usage_records", WINDOW
        )


def test_streams_declare_both_specs() -> None:
    assert _connector(_FakeTransport({})).streams() == (USAGE_RECORDS_SPEC, MESSAGES_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'nope'.*'messages'.*'usage_records'"):
        _connector(_FakeTransport({})).extract("nope", WINDOW)


# --- transport seam + request construction (2.1) ----------------------------


def test_usage_records_request_carries_endpoint_bounds_and_auth() -> None:
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", []))]})
    list(_connector(transport).extract("usage_records", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith(
        f"https://api.twilio.com/2010-04-01/Accounts/{ACCOUNT}/Usage/Records/Daily.json?"
    )
    assert request["headers"]["Authorization"] == f"Basic {BASIC}"
    query = _query(transport)
    assert query["StartDate"] == ["2026-01-01"]
    assert query["EndDate"] == ["2026-01-03"]
    assert query["IncludeSubaccounts"] == ["false"]
    assert query["PageSize"] == ["1000"]


def test_messages_request_carries_datesent_day_bounds() -> None:
    transport = _FakeTransport({"messages": [(200, _payload("messages", []))]})
    list(_connector(transport).extract("messages", WINDOW))
    url = transport.requests[0]["url"]
    assert url.startswith(f"https://api.twilio.com/2010-04-01/Accounts/{ACCOUNT}/Messages.json?")
    assert "DateSent%3E=2026-01-01" in url
    assert "DateSent%3C=2026-01-03" in url
    assert "PageSize=1000" in url
    query = _query(transport)
    assert query["DateSent>"] == ["2026-01-01"]
    assert query["DateSent<"] == ["2026-01-03"]


def test_historical_window_bounds_come_from_window_not_wall_clock() -> None:
    historical = ExtractWindow(
        start=datetime(2025, 6, 10, tzinfo=UTC),
        end=datetime(2025, 6, 12, tzinfo=UTC),
    )
    transport = _FakeTransport(
        {
            "usage": [(200, _payload("usage_records", []))],
            "messages": [(200, _payload("messages", []))],
        }
    )
    connector = _connector(transport)
    list(connector.extract("usage_records", historical))
    list(connector.extract("messages", historical))
    usage_query = _query(transport, 0)
    assert usage_query["StartDate"] == ["2025-06-10"]
    assert usage_query["EndDate"] == ["2025-06-12"]
    messages_url = transport.requests[1]["url"]
    assert "DateSent%3E=2025-06-10" in messages_url
    assert "DateSent%3C=2025-06-12" in messages_url


# --- window semantics (2.2) -------------------------------------------------


def test_usage_records_boundary_days_never_leak_into_result() -> None:
    rows = [
        _usage_row("2026-01-03", category="mms-outbound"),  # end day: fetched, then dropped
        _usage_row("2025-12-31", category="calls-outbound"),  # before StartDate: dropped
        _usage_row("2026-01-02", category="sms-outbound"),
        _usage_row("2026-01-01", category="sms-outbound"),
    ]
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", rows))]})
    emitted = _rows_of(_connector(transport).extract("usage_records", WINDOW))
    assert [(row["start_date"], row["category"]) for row in emitted] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "sms-outbound"),
        (datetime(2026, 1, 2, tzinfo=UTC), "sms-outbound"),
    ]
    assert _query(transport)["EndDate"] == ["2026-01-03"]  # inclusive server bound


def test_usage_sub_day_window_emits_no_synthesized_row() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    rows = [
        _usage_row("2025-12-31"),  # day preceding the window: never emitted
        _usage_row("2026-01-01"),
    ]
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", rows))]})
    batches = list(_connector(transport).extract("usage_records", window))
    assert batches == []
    query = _query(transport)
    assert query["StartDate"] == ["2026-01-01"]
    assert query["EndDate"] == ["2026-01-01"]


def test_messages_selected_on_half_open_date_sent_bounds() -> None:
    rows = [
        _message_row("Sat, 03 Jan 2026 00:00:00 +0000", sid="SMoutend"),  # == end: dropped
        _message_row("Wed, 31 Dec 2025 23:59:59 +0000", sid="SMbefore"),  # < start: dropped
        _message_row("Thu, 01 Jan 2026 00:00:00 +0000", sid="SMatstart"),  # == start: kept
        _message_row("Fri, 02 Jan 2026 23:59:59 +0000", sid="SMin"),  # kept
    ]
    transport = _FakeTransport({"messages": [(200, _payload("messages", rows))]})
    emitted = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert [row["sid"] for row in emitted] == ["SMatstart", "SMin"]
    assert emitted[0]["event_date"] == date(2026, 1, 1)


def test_message_created_inside_but_sent_outside_is_not_emitted() -> None:
    created_inside_sent_after = _message_row(
        "Sun, 04 Jan 2026 09:00:00 +0000",
        sid="SMsentafter",
        date_created="Fri, 02 Jan 2026 12:00:00 +0000",
    )
    created_before_sent_inside = _message_row(
        "Fri, 02 Jan 2026 09:00:00 +0000",
        sid="SMsentinside",
        date_created="Mon, 29 Dec 2025 08:00:00 +0000",
    )
    rows = [created_inside_sent_after, created_before_sent_inside]
    transport = _FakeTransport({"messages": [(200, _payload("messages", rows))]})
    emitted = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert [row["sid"] for row in emitted] == ["SMsentinside"]


def test_null_date_sent_message_skipped_without_error() -> None:
    rows = [
        _message_row(None, sid="SMqueued", status="queued"),
        _message_row("Thu, 01 Jan 2026 00:30:00 +0000", sid="SMsent"),
    ]
    transport = _FakeTransport({"messages": [(200, _payload("messages", rows))]})
    emitted = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert [row["sid"] for row in emitted] == ["SMsent"]


# --- pagination (2.3) -------------------------------------------------------


def test_next_page_uri_followed_without_original_query() -> None:
    next_uri = f"/2010-04-01/Accounts/{ACCOUNT}/Usage/Records/Daily.json?Page=1&PageSize=1000"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload("usage_records", [_usage_row("2026-01-01")], next_uri)),
        (200, _payload("usage_records", [_usage_row("2026-01-02", category="mms-outbound")])),
    ]
    transport = _FakeTransport({"usage": pages})
    emitted = _rows_of(_connector(transport).extract("usage_records", WINDOW))
    assert [(row["start_date"], row["category"]) for row in emitted] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "sms-outbound"),
        (datetime(2026, 1, 2, tzinfo=UTC), "mms-outbound"),
    ]
    assert len(transport.requests) == 2
    assert transport.requests[1]["url"] == f"https://api.twilio.com{next_uri}"
    assert transport.requests[1]["headers"]["Authorization"] == f"Basic {BASIC}"


def test_null_next_page_uri_terminates_paging() -> None:
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", [_usage_row("2026-01-01")]))]})
    list(_connector(transport).extract("usage_records", WINDOW))
    assert len(transport.requests) == 1  # explicit next_page_uri: null


def test_failed_second_page_raises_with_zero_batches() -> None:
    next_uri = f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json?Page=1&PageSize=1000"
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload("messages", [_message_row("Thu, 01 Jan 2026 00:30:00 +0000")], next_uri)),
        (500, b"Internal Server Error"),
    ]
    transport = _FakeTransport({"messages": pages})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        batches.extend(_connector(transport).extract("messages", WINDOW))
    assert batches == []


# --- projection, ordering, batching (2.4) -----------------------------------


def test_string_prices_and_counts_convert_to_declared_types() -> None:
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", [_usage_row("2026-01-01")]))]})
    usage_row = _rows_of(_connector(transport).extract("usage_records", WINDOW))[0]
    assert usage_row["price"] == -1.25 and isinstance(usage_row["price"], float)
    assert usage_row["count"] == 10 and isinstance(usage_row["count"], int)
    assert usage_row["start_date"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert usage_row["event_date"] == date(2026, 1, 1)

    transport = _FakeTransport(
        {"messages": [(200, _payload("messages", [_message_row("Thu, 01 Jan 2026 00:30:00 +0000")]))]}
    )
    message_row = _rows_of(_connector(transport).extract("messages", WINDOW))[0]
    assert message_row["price"] == -0.0075 and isinstance(message_row["price"], float)
    assert message_row["num_segments"] == 1 and isinstance(message_row["num_segments"], int)
    assert message_row["date_sent"] == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)
    assert message_row["event_date"] == date(2026, 1, 1)


def test_absent_optional_keys_become_null() -> None:
    row = _message_row("Thu, 01 Jan 2026 00:30:00 +0000")
    del row["price"], row["error_message"], row["num_segments"]
    transport = _FakeTransport({"messages": [(200, _payload("messages", [row]))]})
    emitted = _rows_of(_connector(transport).extract("messages", WINDOW))
    assert emitted[0]["price"] is None
    assert emitted[0]["error_message"] is None
    assert emitted[0]["num_segments"] is None


@pytest.mark.parametrize(
    ("stream", "missing"),
    [
        ("usage_records", "category"),
        ("messages", "date_created"),
    ],
)
def test_missing_mandatory_field_raises_naming_stream_and_field(
    stream: str, missing: str
) -> None:
    if stream == "usage_records":
        row = _usage_row("2026-01-01")
        bucket = "usage"
    else:
        row = _message_row("Thu, 01 Jan 2026 00:30:00 +0000")
        bucket = "messages"
    del row[missing]
    transport = _FakeTransport({bucket: [(200, _payload(stream, [row]))]})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        batches.extend(_connector(transport).extract(stream, WINDOW))
    assert missing in str(excinfo.value)
    assert stream in str(excinfo.value)
    assert batches == []


def test_deterministic_order_under_shuffled_api_order() -> None:
    usage_rows = [
        _usage_row("2026-01-02", category="sms-outbound"),
        _usage_row("2026-01-01", category="sms-outbound"),
        _usage_row("2026-01-01", category="mms-outbound"),
        _usage_row("2026-01-01", category="calls-outbound"),
    ]
    message_rows = [
        _message_row("Fri, 02 Jan 2026 10:00:00 +0000", sid="SM2"),
        _message_row("Thu, 01 Jan 2026 10:00:00 +0000", sid="SM4"),
        _message_row("Thu, 01 Jan 2026 10:00:00 +0000", sid="SM3"),
        _message_row("Thu, 01 Jan 2026 09:00:00 +0000", sid="SM1"),
    ]
    transport = _FakeTransport(
        {
            "usage": [(200, _payload("usage_records", usage_rows))],
            "messages": [(200, _payload("messages", message_rows))],
        }
    )
    connector = _connector(transport)
    usage_emitted = _rows_of(connector.extract("usage_records", WINDOW))
    assert [(row["start_date"], row["category"]) for row in usage_emitted] == [
        (datetime(2026, 1, 1, tzinfo=UTC), "calls-outbound"),
        (datetime(2026, 1, 1, tzinfo=UTC), "mms-outbound"),
        (datetime(2026, 1, 1, tzinfo=UTC), "sms-outbound"),
        (datetime(2026, 1, 2, tzinfo=UTC), "sms-outbound"),
    ]
    messages_emitted = _rows_of(connector.extract("messages", WINDOW))
    assert [row["sid"] for row in messages_emitted] == ["SM1", "SM3", "SM4", "SM2"]


def test_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(twilio_module, "_BATCH_ROWS", 2)
    rows = [_usage_row("2026-01-01", category=f"category-{index}") for index in range(5)]
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", rows))]})
    batches = list(_connector(transport).extract("usage_records", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(USAGE_RECORDS_SPEC.schema, check_metadata=False)


def test_undeclared_response_fields_leave_stream_unchanged() -> None:
    row = _message_row(
        "Thu, 01 Jan 2026 00:30:00 +0000",
        media_url="https://api.twilio.com/media/ME00000000000000000000000000000000",
        more_info="https://www.twilio.com/docs/errors/20003",
    )
    transport = _FakeTransport({"messages": [(200, _payload("messages", [row]))]})
    batches = list(_connector(transport).extract("messages", WINDOW))
    assert batches[0].schema.equals(MESSAGES_SPEC.schema, check_metadata=False)
    emitted = batches[0].to_pylist()[0]
    assert "media_url" not in emitted and "more_info" not in emitted
    assert set(emitted) == set(MESSAGES_SPEC.schema.names)


# --- failure translation (3.1) ----------------------------------------------


def test_twilio_error_payload_raises_with_code_status_and_message() -> None:
    body = json.dumps(
        {
            "status": 401,
            "code": 20003,
            "message": "Authenticate",
            "more_info": "https://www.twilio.com/docs/errors/20003",
        }
    ).encode()
    transport = _FakeTransport({"usage": [(401, body)]})
    with pytest.raises(TwilioApiError) as excinfo:
        list(_connector(transport).extract("usage_records", WINDOW))
    message = str(excinfo.value)
    assert "401" in message
    assert "20003" in message
    assert "Authenticate" in message


def test_http_failure_raises_with_status_endpoint_and_snippet() -> None:
    transport = _FakeTransport({"messages": [(500, b"  Internal   Server Error  ")]})
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("messages", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 500" in message
    assert f"/Accounts/{ACCOUNT}/Messages.json" in message
    assert "Internal Server Error" in message


def test_http_401_without_error_payload_raises_permission_error() -> None:
    transport = _FakeTransport({"usage": [(401, b"Unauthorized")]})
    with pytest.raises(PermissionError, match="HTTP 401"):
        list(_connector(transport).extract("usage_records", WINDOW))


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport({"usage": [(200, b"<html>gateway error</html>")]})
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("usage_records", WINDOW))


def test_unexpected_payload_structure_raises_describing_parse_failure() -> None:
    transport = _FakeTransport({"usage": [(200, b'"just a string"')]})
    with pytest.raises(ValueError, match="'usage_records' list"):
        list(_connector(transport).extract("usage_records", WINDOW))

    transport = _FakeTransport({"usage": [(200, json.dumps({"messages": []}).encode())]})
    with pytest.raises(ValueError, match="'usage_records' list"):
        list(_connector(transport).extract("usage_records", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport({"usage": [URLError("dns failure")]})
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("usage_records", WINDOW))


def test_error_payload_on_later_page_emits_zero_batches() -> None:
    next_uri = f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json?Page=1&PageSize=1000"
    error_body = json.dumps(
        {"status": 401, "code": 20003, "message": "Authenticate"}
    ).encode()
    pages: list[tuple[int, bytes] | Exception] = [
        (200, _payload("messages", [_message_row("Thu, 01 Jan 2026 00:30:00 +0000")], next_uri)),
        (401, error_body),
    ]
    transport = _FakeTransport({"messages": pages})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(TwilioApiError, match="20003"):
        batches.extend(_connector(transport).extract("messages", WINDOW))
    assert batches == []


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_1_populated_window_matches_spec() -> None:
    usage_rows = [
        _usage_row("2026-01-01"),
        _usage_row("2026-01-02", category="mms-outbound"),
    ]
    message_rows = [
        _message_row("Thu, 01 Jan 2026 00:30:00 +0000"),
        _message_row("Fri, 02 Jan 2026 12:00:00 +0000", sid="SM00000000000000000000000000000002"),
    ]
    transport = _FakeTransport(
        {
            "usage": [(200, _payload("usage_records", usage_rows))],
            "messages": [(200, _payload("messages", message_rows))],
        }
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"usage_records": 2, "messages": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    counts = assert_connector_contract(_connector(_empty_transport()), WINDOW)
    assert counts == {"usage_records": 0, "messages": 0}
    for spec in (USAGE_RECORDS_SPEC, MESSAGES_SPEC):
        connector = _connector(_empty_transport())
        reader = as_batch_reader(spec, connector.extract(spec.name, WINDOW))
        try:
            assert reader.schema.equals(spec.schema, check_metadata=False)
            assert list(reader) == []
        finally:
            reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    usage_rows = [
        _usage_row("2026-01-02", category="mms-outbound"),
        _usage_row("2026-01-01", category="sms-outbound"),
    ]
    message_rows = [
        _message_row("Fri, 02 Jan 2026 12:00:00 +0000", sid="SM00000000000000000000000000000002"),
        _message_row("Thu, 01 Jan 2026 00:30:00 +0000"),
    ]

    def run() -> dict[str, list[dict[str, Any]]]:
        transport = _FakeTransport(
            {
                "usage": [(200, _payload("usage_records", usage_rows))],
                "messages": [(200, _payload("messages", message_rows))],
            }
        )
        connector = _connector(transport)
        return {
            "usage_records": _rows_of(connector.extract("usage_records", WINDOW)),
            "messages": _rows_of(connector.extract("messages", WINDOW)),
        }

    first, second = run(), run()
    assert first == second
    assert len(first["usage_records"]) == len(usage_rows)
    assert len(first["messages"]) == len(message_rows)


@pytest.mark.parametrize(
    ("status", "body", "error", "needle"),
    [
        (200, b"<html>not json</html>", ValueError, "not valid JSON"),
        (
            401,
            json.dumps({"status": 401, "code": 20003, "message": "Authenticate"}).encode(),
            TwilioApiError,
            "20003",
        ),
        (200, b'"just a string"', ValueError, "'messages' list"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    status: int, body: bytes, error: type[Exception], needle: str
) -> None:
    transport = _FakeTransport({"messages": [(status, body)]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(error, match=needle):
        emitted.extend(_connector(transport).extract("messages", WINDOW))
    assert emitted == []


def test_5_schema_drift_extra_field_leaves_stream_unchanged() -> None:
    row = _usage_row("2026-01-01", new_source_field="unexpected")
    transport = _FakeTransport({"usage": [(200, _payload("usage_records", [row]))]})
    batches = list(_connector(transport).extract("usage_records", WINDOW))
    assert batches[0].schema.equals(USAGE_RECORDS_SPEC.schema, check_metadata=False)
    emitted = batches[0].to_pylist()[0]
    assert "new_source_field" not in emitted
    assert set(emitted) == set(USAGE_RECORDS_SPEC.schema.names)


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    row = _message_row("Thu, 01 Jan 2026 00:30:00 +0000")
    del row["sid"]
    transport = _FakeTransport({"messages": [(200, _payload("messages", [row]))]})
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="sid"):
        batches.extend(_connector(transport).extract("messages", WINDOW))
    assert batches == []
