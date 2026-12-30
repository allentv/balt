"""Unit tests for the Auth0 connector: AGENTS.md's five mandated cases + paging.

All HTTP goes through ``FakeTransport``, a canned implementation of the token
endpoint and ``GET /api/v2/users`` / ``GET /api/v2/logs`` with the real API's
semantics: plain JSON array pages, inclusive Lucene range pre-filtering
(``field:[start TO end]``), ascending sort, ``per_page=100``, and the
1,000-result search cap (offset pagination past the cap fails with the
documented message so the connector must split the window). Fixtures are
sanitized inline payloads; no network is ever touched.
"""

import io
import json
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.auth0 import (
    LOGS_SPEC,
    USERS_SPEC,
    Auth0APIError,
    Auth0Connector,
    Auth0Settings,
)
from balt.testing import assert_connector_contract

DOMAIN = "example.auth0.com"
CLIENT_ID = "sanitized-client-id"
CLIENT_SECRET = "sanitized-client-secret"
TOKEN = "sanitized-access-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)


def make_user(user_id: str, created_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Auth0 user payload; ``overrides`` inject extras, nulls, or gaps."""
    user: dict[str, Any] = {
        "user_id": user_id,
        "email": f"{user_id}@example.com",
        "email_verified": True,
        "name": "Ada Example",
        "nickname": "ada",
        "picture": "https://example.com/avatar.png",
        "created_at": created_at,
        "updated_at": created_at,
        "logins_count": 7,
        # undeclared source fields: must never reach the emitted stream
        "identities": [{"provider": "auth0", "user_id": user_id}],
        "app_metadata": {"plan": "free"},
        "last_login": "2026-06-01T10:15:00.000Z",
    }
    user.update(overrides)
    return user


def make_log(log_id: str, when: str, **overrides: Any) -> dict[str, Any]:
    """One sanitized Auth0 tenant-log payload."""
    log: dict[str, Any] = {
        "log_id": log_id,
        "date": when,
        "type": "s",
        "description": "Successful login",
        "connection": "Username-Password-Authentication",
        "client_name": "Example App",
        "user_id": "auth0|user-1",
        "ip": "203.0.113.7",
        # undeclared source fields: must never reach the emitted stream
        "user_agent": "Mozilla/5.0",
        "details": {"body": {}},
    }
    log.update(overrides)
    return log


BOUNDARY_USERS = [
    make_user("u-0959", "2026-06-01T09:59:00.000Z"),
    make_user("u-1000", "2026-06-01T10:00:00.000Z"),
    make_user("u-1030", "2026-06-01T10:30:00.000Z"),
    make_user("u-1159", "2026-06-01T11:59:00.000Z"),
    make_user("u-1200", "2026-06-01T12:00:00.000Z"),
]
BOUNDARY_LOGS = [
    make_log("l-0959", "2026-06-01T09:59:00.000Z"),
    make_log("l-1000", "2026-06-01T10:00:00.000Z"),
    make_log("l-1030", "2026-06-01T10:30:00.000Z"),
    make_log("l-1159", "2026-06-01T11:59:00.000Z"),
    make_log("l-1200", "2026-06-01T12:00:00.000Z"),
]
POPULATED_USERS = BOUNDARY_USERS  # 3 of the 5 fall inside WINDOW
POPULATED_LOGS = BOUNDARY_LOGS


def _http_error(
    url: str, code: int, body: bytes, headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    message = Message()
    for key, value in (headers or {}).items():
        message[key] = value
    return urllib.error.HTTPError(url, code, "Error", message, io.BytesIO(body))


def _parse_bound(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class FakeTransport:
    """Canned token + list endpoints honoring the real API's paging rules.

    The list side filters records by the ``q`` range pre-filter **inclusively**
    (Lucene bounds are inclusive), so only the connector's exact client-side
    ``[start, end)`` re-check can drop the ``end`` boundary. ``cap`` is the
    offset-pagination limit: pages starting at/after ``cap`` records fail with
    the API's documented 1,000-result message. Records with a null/absent time
    field are passed through so the client-side null exclusion is exercised.
    """

    def __init__(
        self,
        users: list[dict[str, Any]] | None = None,
        logs: list[dict[str, Any]] | None = None,
        *,
        cap: int = 1_000,
        token_body: bytes = b'{"access_token": "sanitized-access-token", "expires_in": 86400}',
        token_error: BaseException | None = None,
        list_error: BaseException | None = None,
        raw_body: bytes | None = None,
        url_error: BaseException | None = None,
    ) -> None:
        self.users = users if users is not None else []
        self.logs = logs if logs is not None else []
        self.cap = cap
        self.token_body = token_body
        self.token_error = token_error
        self.list_error = list_error
        self.raw_body = raw_body
        self.url_error = url_error
        self.token_calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
        self.list_calls: list[tuple[str, dict[str, str]]] = []

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if self.url_error is not None:
            raise self.url_error
        if url.endswith("/oauth/token"):
            self.token_calls.append((method, url, dict(headers), body))
            if self.token_error is not None:
                raise self.token_error
            return self.token_body
        self.list_calls.append((url, dict(headers)))
        if self.list_error is not None:
            raise self.list_error
        if self.raw_body is not None:
            return self.raw_body
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        field, _, rest = query["q"][0].partition(":[")
        start = _parse_bound(rest[:-1].split(" TO ")[0])
        end = _parse_bound(rest[:-1].split(" TO ")[1])
        page = int(query["page"][0])
        per_page = int(query["per_page"][0])
        records = self.users if field == "created_at" else self.logs
        in_window = [
            record
            for record in records
            if record.get(field) is None or start <= _parse_bound(record[field]) <= end
        ]
        in_window.sort(key=lambda record: record[field] or "")
        offset = page * per_page
        if offset >= self.cap:
            raise _http_error(
                url,
                400,
                b'{"error": "invalid_query", "error_description": "You can only page '
                b'through the first 1000 records"}',
            )
        return json.dumps(in_window[offset : offset + per_page]).encode()


def _connector(transport: FakeTransport) -> Auth0Connector:
    return Auth0Connector(
        domain=DOMAIN, client_id=CLIENT_ID, client_secret=CLIENT_SECRET, transport=transport
    )


def _rows(
    connector: Auth0Connector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_AUTH0_DOMAIN", raising=False)
    monkeypatch.delenv("BALT_AUTH0_CLIENT_ID", raising=False)
    monkeypatch.delenv("BALT_AUTH0_CLIENT_SECRET", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_declare_users_and_logs() -> None:
    connector = Auth0Connector()  # streams() needs no configuration
    assert connector.streams() == (USERS_SPEC, LOGS_SPEC)
    assert [spec.name for spec in connector.streams()] == ["users", "logs"]
    for spec in connector.streams():
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert spec.schema.get_field_index("event_date") >= 0


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(
            name="naive-ts",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="US/Eastern"))]),
        )


def test_stream_spec_rejects_unknown_partition_column() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(
            name="bad-partition",
            schema=pa.schema([pa.field("ts", pa.timestamp("us", tz="UTC"))]),
            partition_by=("event_date",),
        )


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AUTH0_DOMAIN", "env.auth0.com")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_SECRET", "env-client-secret")
    settings = Auth0Settings()  # no connector involved: pure env load
    assert settings.domain == "env.auth0.com"
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    for name, env_var in (
        ("domain", "BALT_AUTH0_DOMAIN"),
        ("client_id", "BALT_AUTH0_CLIENT_ID"),
        ("client_secret", "BALT_AUTH0_CLIENT_SECRET"),
    ):
        description = Auth0Settings.model_fields[name].description or ""
        assert env_var in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AUTH0_DOMAIN", "env.auth0.com")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    list(Auth0Connector(transport=transport).extract("users", WINDOW))
    _method, url, _headers, body = transport.token_calls[0]
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert url == "https://env.auth0.com/oauth/token"
    assert form["client_id"] == ["env-client-id"]
    assert form["client_secret"] == ["env-client-secret"]


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AUTH0_DOMAIN", "env.auth0.com")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_AUTH0_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    connector = Auth0Connector(
        domain="ctor.auth0.com",
        client_id="ctor-client-id",
        client_secret="ctor-client-secret",
        transport=transport,
    )
    list(connector.extract("users", WINDOW))
    _method, url, _headers, body = transport.token_calls[0]
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert url == "https://ctor.auth0.com/oauth/token"
    assert form["client_id"] == ["ctor-client-id"]
    assert form["client_secret"] == ["ctor-client-secret"]


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_AUTH0_DOMAIN"),
        ({"domain": DOMAIN}, "BALT_AUTH0_CLIENT_ID"),
        ({"domain": DOMAIN, "client_id": CLIENT_ID}, "BALT_AUTH0_CLIENT_SECRET"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = Auth0Connector(**config, transport=FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("users", WINDOW)  # raises before any token request


def test_domain_normalization_strips_scheme_and_slash() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    connector = Auth0Connector(
        domain=f"https://{DOMAIN}/",
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
        transport=transport,
    )
    list(connector.extract("users", WINDOW))
    _method, token_url, _headers, body = transport.token_calls[0]
    assert token_url == f"https://{DOMAIN}/oauth/token"
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert form["audience"] == [f"https://{DOMAIN}/api/v2/"]
    assert urllib.parse.urlparse(transport.list_calls[0][0]).netloc == DOMAIN


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        Auth0Connector().extract("events", WINDOW)
    assert "'users'" in str(excinfo.value)
    assert "'logs'" in str(excinfo.value)


# --- request construction (2.1, 2.2) ----------------------------------------


def test_token_request_shape() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    list(_connector(transport).extract("users", WINDOW))
    method, url, headers, body = transport.token_calls[0]
    assert method == "POST"
    assert url == f"https://{DOMAIN}/oauth/token"
    assert headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert form["grant_type"] == ["client_credentials"]
    assert form["audience"] == [f"https://{DOMAIN}/api/v2/"]
    assert form["client_id"] == [CLIENT_ID]
    assert form["client_secret"] == [CLIENT_SECRET]


def test_users_query_construction() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    list(_connector(transport).extract("users", WINDOW))
    url, headers = transport.list_calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == f"https://{DOMAIN}/api/v2/users"
    query = urllib.parse.parse_qs(parsed.query)
    start = WINDOW.start.isoformat().replace("+00:00", "Z")
    end = WINDOW.end.isoformat().replace("+00:00", "Z")
    assert query["q"] == [f"created_at:[{start} TO {end}]"]
    assert query["sort"] == ["created_at:1"]
    assert query["page"] == ["0"]
    assert query["per_page"] == ["100"]
    assert query["search_engine"] == ["v3"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_logs_query_construction() -> None:
    transport = FakeTransport(POPULATED_USERS, POPULATED_LOGS)
    list(_connector(transport).extract("logs", WINDOW))
    url, headers = transport.list_calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == f"https://{DOMAIN}/api/v2/logs"
    query = urllib.parse.parse_qs(parsed.query)
    assert query["q"][0].startswith("date:[")
    assert query["sort"] == ["date:1"]
    assert query["per_page"] == ["100"]
    assert "search_engine" not in query  # users-only parameter
    assert headers["Authorization"] == f"Bearer {TOKEN}"


# --- window semantics and pagination (2.2) ----------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    connector = _connector(FakeTransport(BOUNDARY_USERS, BOUNDARY_LOGS))
    users = _rows(connector, "users")
    logs = _rows(connector, "logs")
    assert [row["user_id"] for row in users] == ["u-1000", "u-1030", "u-1159"]
    assert [row["log_id"] for row in logs] == ["l-1000", "l-1030", "l-1159"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    users = [
        make_user("old-1", "2024-03-05T12:00:00.000Z"),
        make_user("old-2", "2024-03-06T12:00:00.000Z"),
        make_user("new-1", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(users)), "users", historical)
    assert [row["user_id"] for row in rows] == ["old-1"]


def test_null_window_time_excludes_record() -> None:
    users = [
        make_user("u-null", None),
        make_user("u-1030", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(users)), "users")
    assert [row["user_id"] for row in rows] == ["u-1030"]


def test_multi_page_fetch_emits_all_records_once_in_order() -> None:
    users = [
        make_user(f"user-{i:04d}", (WINDOW.start + timedelta(seconds=20 * i)).isoformat())
        for i in range(250)
    ]
    transport = FakeTransport(users)
    rows = _rows(_connector(transport), "users")
    assert len(transport.list_calls) == 3  # 100 + 100 + 50, then a short page stops
    assert [row["user_id"] for row in rows] == [f"user-{i:04d}" for i in range(250)]


def test_short_page_ends_pagination() -> None:
    users = [
        make_user(f"user-{i:04d}", (WINDOW.start + timedelta(seconds=40 * i)).isoformat())
        for i in range(150)
    ]
    transport = FakeTransport(users)
    rows = _rows(_connector(transport), "users")
    assert len(transport.list_calls) == 2  # page 2 is short -> stop
    assert [row["user_id"] for row in rows] == [f"user-{i:04d}" for i in range(150)]


def test_time_ties_break_on_id() -> None:
    users = [
        make_user("u-b", "2026-06-01T10:30:00.000Z"),
        make_user("u-a", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(users)), "users")
    assert [row["user_id"] for row in rows] == ["u-a", "u-b"]


def test_event_date_derived_from_window_time() -> None:
    connector = _connector(FakeTransport(POPULATED_USERS, POPULATED_LOGS))
    for stream, time_field in (("users", "created_at"), ("logs", "date")):
        rows = _rows(connector, stream)
        assert rows
        for row in rows:
            assert row["event_date"] == row[time_field].date()


def test_batches_cap_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.auth0.connector._BATCH_ROWS", 2)
    users = [
        make_user(f"user-{i:04d}", (WINDOW.start + timedelta(minutes=i)).isoformat())
        for i in range(5)
    ]
    batches = list(_connector(FakeTransport(users)).extract("users", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(USERS_SPEC.schema, check_metadata=False)


# --- search-cap recovery by time splitting (2.2) ----------------------------


def test_search_cap_splits_window_without_duplicates() -> None:
    # one user per minute over 1200 minutes: beyond the 1000-result linear cap
    start = datetime(2026, 6, 1, 0, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(minutes=1200))
    users = [
        make_user(f"user-{i:04d}", (start + timedelta(minutes=i)).isoformat())
        for i in range(1200)
    ]
    transport = FakeTransport(users)  # default cap: pages must stay under 1000 results
    rows = _rows(_connector(transport), "users", window)
    assert [row["user_id"] for row in rows] == [f"user-{i:04d}" for i in range(1200)]
    queried_starts = {
        urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["q"][0].split(" TO ")[0]
        for url, _headers in transport.list_calls
    }
    assert len(queried_starts) > 1  # the window was split into sub-windows


def test_server_cap_rejection_splits_window() -> None:
    # the server rejects earlier than the documented cap (cap=200), so recovery
    # must react to the API's 1,000-result message mid-pagination
    start = datetime(2026, 6, 2, 0, tzinfo=UTC)
    window = ExtractWindow(start=start, end=start + timedelta(minutes=500))
    users = [
        make_user(f"user-{i:04d}", (start + timedelta(minutes=i)).isoformat())
        for i in range(500)
    ]
    transport = FakeTransport(users, cap=200)
    rows = _rows(_connector(transport), "users", window)
    assert [row["user_id"] for row in rows] == [f"user-{i:04d}" for i in range(500)]
    queried_starts = {
        urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["q"][0].split(" TO ")[0]
        for url, _headers in transport.list_calls
    }
    assert len(queried_starts) > 1


# --- failure translation (2.1, 2.3) -----------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_raises_with_status_and_endpoint(code: int) -> None:
    transport = FakeTransport(
        POPULATED_USERS,
        list_error=_http_error(f"https://{DOMAIN}/api/v2/users", code, b"denied"),
    )
    with pytest.raises(Auth0APIError) as excinfo:
        _connector(transport).extract("users", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert transport.list_calls[0][0] in message  # endpoint
    assert "read:users" in message  # actionable scope hint


def test_rate_limited_response_is_actionable_and_not_retried() -> None:
    transport = FakeTransport(
        POPULATED_USERS,
        list_error=_http_error(
            f"https://{DOMAIN}/api/v2/users",
            429,
            b"slow down",
            headers={
                "x-ratelimit-limit": "2",
                "x-ratelimit-remaining": "0",
                "x-ratelimit-reset": "1767254400",
            },
        ),
    )
    with pytest.raises(Auth0APIError) as excinfo:
        _connector(transport).extract("users", WINDOW)
    message = str(excinfo.value)
    assert "429" in message
    assert "x-ratelimit-limit=2" in message
    assert "x-ratelimit-remaining=0" in message
    assert "x-ratelimit-reset=1767254400" in message
    assert "not retried" in message
    assert len(transport.list_calls) == 1  # no in-process retry


def test_unreachable_host_preserves_original_failure() -> None:
    transport = FakeTransport(url_error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        _connector(transport).extract("users", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_token_response_without_access_token_raises() -> None:
    transport = FakeTransport(token_body=b'{"expires_in": 86400}')
    with pytest.raises(ValueError, match="oauth/token"):
        _connector(transport).extract("users", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport(raw_body=b"<html>not json</html>")
    with pytest.raises(ValueError, match="not valid JSON"):
        _connector(transport).extract("users", WINDOW)


def test_non_array_payload_raises_value_error() -> None:
    transport = FakeTransport(raw_body=b'{"error": "ok"}')
    with pytest.raises(ValueError, match="not a JSON array"):
        _connector(transport).extract("users", WINDOW)


# --- schema drift (2.2, 2.3) ------------------------------------------------


def test_5_extra_source_field_leaves_stream_unchanged() -> None:
    """Case 5a — a source field added after the spec leaves the stream unchanged."""
    user = make_user("u-1", "2026-06-01T10:30:00.000Z", freshly_added_field="ignored")
    batches = list(_connector(FakeTransport([user])).extract("users", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(USERS_SPEC.schema, check_metadata=False)
    assert "freshly_added_field" not in batches[0].schema.names
    row = batches[0].to_pylist()[0]
    assert "freshly_added_field" not in row
    assert "identities" not in row  # undeclared source field dropped
    assert row["email"] == "u-1@example.com"


def test_5_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    user = make_user("u-1", "2026-06-01T10:30:00.000Z")
    del user["email"]
    connector = _connector(FakeTransport([user]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'users': declared field 'email'"):
        emitted.extend(connector.extract("users", WINDOW))  # raises eagerly
    assert emitted == []


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema, for both streams."""
    connector = _connector(FakeTransport(POPULATED_USERS, POPULATED_LOGS))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"users": 3, "logs": 3}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(FakeTransport())
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"users": 0, "logs": 0}
    reader = as_batch_reader(USERS_SPEC, connector.extract("users", WINDOW))
    assert reader.schema.equals(USERS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    first = list(_connector(FakeTransport(POPULATED_USERS)).extract("users", WINDOW))
    second = list(_connector(FakeTransport(POPULATED_USERS)).extract("users", WINDOW))
    assert first and second
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))


@pytest.mark.parametrize("scenario", ["missing_config", "unauthorized", "rate_limited", "malformed_body"])
def test_4_error_handling_emits_zero_batches(scenario: str) -> None:
    """Case 4 — config, HTTP, and payload failures raise before any batch."""
    emitted: list[pa.RecordBatch] = []
    if scenario == "missing_config":
        connector = Auth0Connector(transport=FakeTransport())
        expected: type[BaseException] = ValueError
        match = "BALT_AUTH0_DOMAIN"
    elif scenario == "unauthorized":
        connector = _connector(
            FakeTransport(
                list_error=_http_error(f"https://{DOMAIN}/api/v2/users", 401, b"denied")
            )
        )
        expected = Auth0APIError
        match = "401"
    elif scenario == "rate_limited":
        connector = _connector(
            FakeTransport(
                list_error=_http_error(
                    f"https://{DOMAIN}/api/v2/users",
                    429,
                    b"slow down",
                    headers={"x-ratelimit-limit": "2", "x-ratelimit-remaining": "0"},
                )
            )
        )
        expected = Auth0APIError
        match = "x-ratelimit-limit=2"
    else:
        connector = _connector(FakeTransport(raw_body=b"<html>not json</html>"))
        expected = ValueError
        match = "not valid JSON"
    with pytest.raises(expected, match=match):
        emitted.extend(connector.extract("users", WINDOW))
    assert emitted == []
