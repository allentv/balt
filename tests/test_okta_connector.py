"""Unit tests for the Okta connector: AGENTS.md's five mandated cases.

All HTTP goes through ``FakeTransport``, a canned implementation of
``GET /api/v1/users`` and ``GET /api/v1/logs`` with the real API's semantics
(``Link: rel="next"`` cursor pagination, ISO-8601 window bounds, SSWS auth).
Fixtures are sanitized inline payloads; no network is ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.okta import (
    LOGS_SPEC,
    USERS_SPEC,
    OktaAPIError,
    OktaConnector,
    OktaSettings,
)
from balt.connectors.okta.connector import TransportResponse
from balt.testing import assert_connector_contract

ORG_URL = "https://dev123.okta.com"
API_TOKEN = "sanitized-okta-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def make_user(user_id: str, created: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Okta user payload; ``overrides`` inject extras or nulls."""
    user: dict[str, Any] = {
        "id": user_id,
        "status": "ACTIVE",
        "created": created,
        "activated": created,
        "statusChanged": created,
        "lastUpdated": created,
        "profile": {
            "login": f"{user_id}@example.com",
            "email": f"{user_id}@example.com",
            "firstName": "Ada",
            "lastName": "Lovelace",
            "locale": "en-US",  # undeclared profile field
        },
        # undeclared payload baggage: must never reach the emitted stream
        "credentials": {"provider": {"type": "OKTA"}},
        "links": {"self": {"href": f"https://dev123.okta.com/api/v1/users/{user_id}"}},
    }
    user.update(overrides)
    return user


def make_event(event_id: str, published: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized System Log event payload; ``overrides`` inject extras or nulls."""
    event: dict[str, Any] = {
        "uuid": event_id,
        "published": published,
        "eventType": "user.session.start",
        "displayMessage": "User login",
        "severity": "INFO",
        "outcome": {"result": "SUCCESS", "reason": "USER_GRANTED"},  # reason undeclared
        "actor": {
            "id": "00u1example",
            "type": "User",
            "alternateId": "ada@example.com",
            "displayName": "Ada Lovelace",
        },
        "client": {
            "ipAddress": "203.0.113.7",
            "userAgent": {"raw": "Sanitized UA"},  # undeclared
        },
        "target": [{"id": "o1example", "type": "AppInstance"}],  # undeclared
        "debugContext": {"debugData": {"requestUri": "/login"}},  # undeclared
    }
    event.update(overrides)
    return event


BOUNDARY_USERS = [
    make_user("u-0959", "2026-01-01T09:59:59.999Z"),
    make_user("u-1000", "2026-01-01T10:00:00.000Z"),
    make_user("u-1030", "2026-01-01T10:30:00.000Z"),
    make_user("u-1159", "2026-01-01T11:59:59.999Z"),
    make_user("u-1200", "2026-01-01T12:00:00.000Z"),
]
BOUNDARY_EVENTS = [
    make_event("evt-0959", "2026-01-01T09:59:59.999Z"),
    make_event("evt-1000", "2026-01-01T10:00:00.000Z"),
    make_event("evt-1030", "2026-01-01T10:30:00.777Z"),
    make_event("evt-1159", "2026-01-01T11:59:59.999Z"),
    make_event("evt-1200", "2026-01-01T12:00:00.000Z"),
]
# 3 of the 5 records of each stream fall inside WINDOW
POPULATED_USERS = BOUNDARY_USERS
POPULATED_EVENTS = BOUNDARY_EVENTS


def _http_error(
    url: str, code: int, body: bytes = b"", headers: Message | None = None
) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "Error", headers or Message(), io.BytesIO(body))


class FakeTransport:
    """Canned Okta transport serving per-stream record pages with ``Link`` headers.

    Dispatches on the request path (``/users`` vs ``/logs``); ``page_size``
    chunks records with a synthetic ``offset`` cursor so the connector must
    follow the returned ``rel="next"`` link verbatim to see later pages.
    """

    def __init__(
        self,
        users: Sequence[dict[str, Any]] = (),
        logs: Sequence[dict[str, Any]] = (),
        *,
        page_size: int | None = None,
        link_next: bool = True,
        error: urllib.error.HTTPError | None = None,
        url_error: urllib.error.URLError | None = None,
        raw_body: bytes | None = None,
    ) -> None:
        self.users = list(users)
        self.logs = list(logs)
        self.page_size = page_size
        self.link_next = link_next
        self.error = error
        self.url_error = url_error
        self.raw_body = raw_body
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self.url_error is not None:
            raise self.url_error
        if self.error is not None:
            raise self.error
        if self.raw_body is not None:
            return TransportResponse(body=self.raw_body)
        parsed = urllib.parse.urlparse(url)
        records = self.logs if parsed.path.endswith("/logs") else self.users
        query = dict(urllib.parse.parse_qsl(parsed.query))
        offset = int(query.get("offset", "0"))
        size = self.page_size if self.page_size is not None else max(len(records), 1)
        chunk = records[offset : offset + size]
        link = None
        if self.link_next and offset + size < len(records):
            query["offset"] = str(offset + size)
            next_url = urllib.parse.urlunparse(
                parsed._replace(query=urllib.parse.urlencode(query))
            )
            link = f'<{next_url}>; rel="next"'
        return TransportResponse(body=json.dumps(chunk).encode(), link=link)


def _connector(
    transport: FakeTransport | None = None,
    *,
    org_url: str | None = ORG_URL,
    api_token: str | None = API_TOKEN,
) -> OktaConnector:
    return OktaConnector(org_url, api_token, transport=transport or FakeTransport())


def _rows(
    connector: OktaConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract(stream, window) for row in batch.to_pylist()
    ]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_OKTA_ORG_URL", raising=False)
    monkeypatch.delenv("BALT_OKTA_API_TOKEN", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_declares_users_and_logs_specs() -> None:
    connector = _connector()
    assert [spec.name for spec in connector.streams()] == ["users", "logs"]
    for spec, time_column in ((USERS_SPEC, "created"), (LOGS_SPEC, "published")):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.primary_key
        assert spec.schema.get_field_index("event_date") >= 0
        assert spec.schema.field(time_column).type.tz == "UTC"


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_OKTA_ORG_URL", "https://env.okta.com")
    monkeypatch.setenv("BALT_OKTA_API_TOKEN", "env-token")
    settings = OktaSettings()  # no connector involved: pure env load
    assert settings.org_url == "https://env.okta.com"
    assert settings.api_token == "env-token"
    org_doc = OktaSettings.model_fields["org_url"].description or ""
    token_doc = OktaSettings.model_fields["api_token"].description or ""
    assert "BALT_OKTA_ORG_URL" in org_doc
    assert "BALT_OKTA_API_TOKEN" in token_doc


def test_env_used_when_constructor_omits_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_OKTA_ORG_URL", "env.okta.com")
    monkeypatch.setenv("BALT_OKTA_API_TOKEN", "env-token")
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    connector = OktaConnector(transport=transport)
    list(connector.extract("users", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "SSWS env-token"
    assert url.startswith("https://env.okta.com/api/v1/users?")


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_OKTA_ORG_URL", "env.okta.com")
    monkeypatch.setenv("BALT_OKTA_API_TOKEN", "env-token")
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    connector = OktaConnector(
        "https://ctor.okta.com", "ctor-token", transport=transport
    )
    list(connector.extract("users", WINDOW))
    url, headers = transport.calls[0]
    assert headers["Authorization"] == "SSWS ctor-token"
    assert url.startswith("https://ctor.okta.com/api/v1/users?")


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"api_token": API_TOKEN}, "BALT_OKTA_ORG_URL"),
        ({"org_url": ORG_URL}, "BALT_OKTA_API_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = OktaConnector(**config, transport=FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("users", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("groups", WINDOW)
    assert "'users'" in str(excinfo.value)
    assert "'logs'" in str(excinfo.value)


@pytest.mark.parametrize(
    "org_url",
    ["dev123.okta.com", "dev123.okta.com/", "https://dev123.okta.com/"],
)
def test_org_url_normalized_to_api_base(org_url: str) -> None:
    transport = FakeTransport()
    connector = _connector(transport, org_url=org_url)
    list(connector.extract("users", WINDOW))
    url, _headers = transport.calls[0]
    assert url.startswith("https://dev123.okta.com/api/v1/users?")


# --- request construction (2.1, 2.2) ---------------------------------------


def test_users_search_pre_filter_is_widened_and_encoded() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    list(_connector(transport).extract("users", WINDOW))
    url, _headers = transport.calls[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert query["search"] == [
        'created ge "2026-01-01T09:59:59.000Z" and created lt "2026-01-01T12:00:01.000Z"'
    ]
    assert query["limit"] == ["200"]
    assert "%22" in url  # the search literal is URL-encoded on the wire


def test_logs_bounded_query_is_widened_with_ascending_order() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    list(_connector(transport).extract("logs", WINDOW))
    url, _headers = transport.calls[0]
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    assert query["since"] == ["2026-01-01T09:59:59.000Z"]
    assert query["until"] == ["2026-01-01T12:00:01.000Z"]
    assert query["sortOrder"] == ["ASCENDING"]
    assert query["limit"] == ["1000"]


def test_sws_header_sent_on_every_request_of_both_streams() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"users": 3, "logs": 3}
    assert len(transport.calls) == 2
    for _url, headers in transport.calls:
        assert headers["Authorization"] == f"SSWS {API_TOKEN}"


# --- window semantics (spec: Window bounds drive every extraction) ----------


def test_half_open_window_filters_both_boundaries() -> None:
    user_rows = _rows(_connector(FakeTransport(POPULATED_USERS)), "users")
    assert [row["id"] for row in user_rows] == ["u-1000", "u-1030", "u-1159"]
    event_rows = _rows(_connector(FakeTransport(logs=POPULATED_EVENTS)), "logs")
    assert [row["uuid"] for row in event_rows] == ["evt-1000", "evt-1030", "evt-1159"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    users = [
        make_user("old-1", "2024-03-05T12:00:00.000Z"),
        make_user("old-2", "2024-03-06T12:00:00.000Z"),
        make_user("new-1", "2026-01-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(users)), "users", historical)
    assert [row["id"] for row in rows] == ["old-1"]


def test_null_window_time_excludes_record() -> None:
    users = [
        make_user("u-1", None),
        make_user("u-2", "2026-01-01T10:30:00.000Z"),
    ]
    events = [make_event("evt-1", None)]
    connector = _connector(FakeTransport(users, events))
    assert [row["id"] for row in _rows(connector, "users")] == ["u-2"]
    assert _rows(connector, "logs") == []


def test_unparsable_timestamp_raises_naming_stream_and_column() -> None:
    users = [make_user("u-1", "not-a-timestamp")]
    with pytest.raises(ValueError, match="stream 'users': field 'created'"):
        _rows(_connector(FakeTransport(users)), "users")


def test_naive_timestamp_is_rejected() -> None:
    users = [make_user("u-1", "2026-01-01T10:30:00")]
    with pytest.raises(ValueError, match="stream 'users': field 'created'"):
        _rows(_connector(FakeTransport(users)), "users")


# --- pagination and determinism (spec: Cursor pagination is deterministic) ---


def test_next_link_followed_verbatim_across_pages() -> None:
    users = [
        make_user(f"u-{i:03d}", (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(5)
    ]
    transport = FakeTransport(users, page_size=2)
    rows = _rows(_connector(transport), "users")
    assert len(transport.calls) == 3  # rel="next" followed across pages
    first_url, _ = transport.calls[0]
    second_url, _ = transport.calls[1]
    assert "offset=2" in second_url
    assert "search=" in second_url  # the whole first-page URL is reused verbatim
    assert first_url.split("?")[0] == second_url.split("?")[0]
    assert [row["id"] for row in rows] == [f"u-{i:03d}" for i in range(5)]


def test_pagination_stops_when_no_next_link() -> None:
    users = [
        make_user(f"u-{i:03d}", (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(5)
    ]
    transport = FakeTransport(users, page_size=2, link_next=False)
    rows = _rows(_connector(transport), "users")
    assert len(transport.calls) == 1  # no rel="next" -> stop immediately
    assert len(rows) == 2  # only the first page's records


def test_batches_flush_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.okta.connector._BATCH_ROWS", 2)
    users = [
        make_user(f"u-{i:03d}", (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(5)
    ]
    batches = list(_connector(FakeTransport(users)).extract("users", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(USERS_SPEC.schema, check_metadata=False)


def test_time_ties_break_on_id() -> None:
    users = [
        make_user("u-b", "2026-01-01T10:30:00.000Z"),
        make_user("u-a", "2026-01-01T10:30:00.000Z"),
        make_user("u-c", "2026-01-01T10:00:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(users)), "users")
    assert [row["id"] for row in rows] == ["u-c", "u-a", "u-b"]


def test_event_date_derived_from_time_field() -> None:
    connector = _connector(FakeTransport(POPULATED_USERS, POPULATED_EVENTS))
    for stream, time_column in (("users", "created"), ("logs", "published")):
        rows = _rows(connector, stream)
        assert rows
        for row in rows:
            assert row["event_date"] == row[time_column].date()


# --- failure translation (3.1, spec: Failures raise actionable errors) ------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_names_endpoint_status_and_scope(code: int) -> None:
    transport = FakeTransport(
        POPULATED_USERS, POPULATED_EVENTS, error=_http_error("https://x", code, b"denied")
    )
    with pytest.raises(OktaAPIError) as excinfo:
        _connector(transport).extract("users", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert transport.calls[0][0] in message
    assert "okta.users.read" in message


def test_logs_auth_failure_names_logs_scope() -> None:
    transport = FakeTransport(
        POPULATED_USERS, POPULATED_EVENTS, error=_http_error("https://x", 401, b"denied")
    )
    with pytest.raises(OktaAPIError) as excinfo:
        _connector(transport).extract("logs", WINDOW)
    assert "okta.logs.read" in str(excinfo.value)


def test_rate_limit_surfaces_headers_without_retry() -> None:
    headers = Message()
    headers["X-Rate-Limit-Limit"] = "60"
    headers["X-Rate-Limit-Remaining"] = "0"
    headers["X-Rate-Limit-Reset"] = "1767246000"
    transport = FakeTransport(
        POPULATED_USERS,
        POPULATED_EVENTS,
        error=_http_error("https://x", 429, b"too many requests", headers),
    )
    with pytest.raises(OktaAPIError) as excinfo:
        _connector(transport).extract("users", WINDOW)
    message = str(excinfo.value)
    assert "429" in message
    assert "X-Rate-Limit-Limit: 60" in message
    assert "X-Rate-Limit-Remaining: 0" in message
    assert "X-Rate-Limit-Reset: 1767246000" in message
    assert "E0000047" in message
    assert len(transport.calls) == 1  # no in-process retry


def test_server_error_includes_status_endpoint_and_body_snippet() -> None:
    transport = FakeTransport(
        POPULATED_USERS, POPULATED_EVENTS, error=_http_error("https://x", 500, b"upstream exploded")
    )
    with pytest.raises(OktaAPIError) as excinfo:
        _connector(transport).extract("users", WINDOW)
    message = str(excinfo.value)
    assert "500" in message
    assert transport.calls[0][0] in message
    assert "upstream exploded" in message


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = FakeTransport(url_error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        _connector(transport).extract("users", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for both streams."""
    transport = FakeTransport(POPULATED_USERS, POPULATED_EVENTS)
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"users": 3, "logs": 3}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty pages
    assert list(connector.extract("users", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"users": 0, "logs": 0}
    reader = as_batch_reader(USERS_SPEC, connector.extract("users", WINDOW))
    assert reader.schema.equals(USERS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    first = list(_connector(FakeTransport(POPULATED_USERS, POPULATED_EVENTS)).extract(
        "users", WINDOW
    ))
    second = list(_connector(FakeTransport(POPULATED_USERS, POPULATED_EVENTS)).extract(
        "users", WINDOW
    ))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        (b"<html>not json</html>", "not valid JSON"),
        (b'{"errorCode": "E0000001"}', "not a JSON array"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(body: bytes, needle: str) -> None:
    """Case 4 — a failed payload raises naming the endpoint with zero batches."""
    transport = FakeTransport(raw_body=body)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert emitted == []
    assert transport.calls[0][0] in str(excinfo.value)


def test_4b_unauthorized_response_emits_zero_batches() -> None:
    """Case 4 — HTTP 401 raises before any batch is emitted."""
    transport = FakeTransport(error=_http_error("https://x", 401, b"invalid token"))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(OktaAPIError, match="401"):
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert emitted == []


def test_5_extra_source_fields_leave_stream_unchanged() -> None:
    """Case 5a — source fields added after the spec was declared are dropped."""
    user = make_user("u-1", "2026-01-01T10:30:00.000Z", freshly_added_field="ignored")
    batches = list(_connector(FakeTransport([user])).extract("users", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(USERS_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert "freshly_added_field" not in row
    assert "credentials" not in row
    assert "links" not in row
    assert row["login"] == "u-1@example.com"


def test_5_users_declared_column_missing_raises_with_zero_batches() -> None:
    """Case 5b — a declared column absent from every record raises, never NULL-fills."""
    user = make_user("u-1", "2026-01-01T10:30:00.000Z")
    del user["status"]
    transport = FakeTransport([user])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'users': declared field 'status'"):
        emitted.extend(_connector(transport).extract("users", WINDOW))
    assert emitted == []


def test_5_logs_declared_column_missing_raises_with_zero_batches() -> None:
    """Case 5b (logs) — a nested declared column absent from every record raises."""
    event = make_event("evt-1", "2026-01-01T10:30:00.000Z")
    event["outcome"] = {"reason": "USER_GRANTED"}  # outcome.result gone from the page
    transport = FakeTransport(logs=[event])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'logs': declared field 'outcome_result'"):
        emitted.extend(_connector(transport).extract("logs", WINDOW))
    assert emitted == []
