"""Unit tests for the PostHog connector: AGENTS.md's five mandated cases.

All HTTP goes through a fake transport against sanitized inline fixtures, so
the suite never touches the network. The five mandated cases (populated
window, empty window, idempotent rerun, error handling, schema drift) run
through `balt.testing.assert_connector_contract`; the remaining tests pin the
window mapping, keyset pagination, projection, ordering, and configuration
rules from the change's design.
"""

import json
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.posthog import (
    ACTIVE_USERS_SPEC,
    EVENTS_SCHEMA,
    EVENTS_SPEC,
    PostHogApiError,
    PostHogConnector,
    PostHogSettings,
    TransportResponse,
)
from balt.connectors.posthog import connector as posthog_connector
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

API_KEY = "phc-sanitized-key"
PROJECT_ID = "12345"
HOST = "https://us.i.posthog.com"
ENDPOINT = f"{HOST}/api/environments/{PROJECT_ID}/query/"

#: Populated window: everything on 2026-01-01 up to noon (historical, past "now").
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)
#: Sub-window used for the exact half-open boundary scenarios.
SUB_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)
#: Window covering exactly two UTC days (for the active_users day scenarios).
TWO_DAYS = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

EVENT_COLUMNS = ["uuid", "timestamp", "event", "distinct_id", "session_id", "properties"]
ACTIVE_USERS_COLUMNS = ["event_date", "active_users"]
DEFAULT_PROPERTIES_JSON = '{"referrer":"https://example.com"}'

Handler = Callable[[str, dict[str, Any]], tuple[int, str]]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_POSTHOG_API_KEY", "BALT_POSTHOG_PROJECT_ID", "BALT_POSTHOG_HOST"):
        monkeypatch.delenv(name, raising=False)


# --- sanitized fixtures ------------------------------------------------------


def _event(
    uuid: str,
    moment: datetime,
    event: str = "page_view",
    distinct_id: str = "user-1",
    session_id: str | None = "session-1",
    properties: dict[str, Any] | str | None = None,
) -> list[Any]:
    """One event row as the Query API returns it (column order: EVENT_COLUMNS)."""
    return [
        uuid,
        moment.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z",
        event,
        distinct_id,
        session_id,
        {"referrer": "https://example.com"} if properties is None else properties,
    ]


def _expected(
    moment: datetime,
    uuid: str,
    event: str = "page_view",
    distinct_id: str = "user-1",
    session_id: str | None = "session-1",
    properties: str = DEFAULT_PROPERTIES_JSON,
) -> dict[str, Any]:
    """The same event projected onto EVENTS_SCHEMA (what extract() must emit)."""
    return {
        "event_date": moment.date(),
        "timestamp": moment,
        "uuid": uuid,
        "event": event,
        "distinct_id": distinct_id,
        "session_id": session_id,
        "properties": properties,
    }


def _fixture_events() -> list[list[Any]]:
    """Window rows (shuffled) plus boundary rows before start and at end."""
    return [
        _event("evt-00000004", datetime(2026, 1, 1, 8, 30, tzinfo=UTC)),
        _event("evt-00000001", datetime(2026, 1, 1, 0, tzinfo=UTC)),
        _event("evt-00000003", datetime(2026, 1, 1, 11, 59, 59, 999999, tzinfo=UTC)),
        _event("evt-00000002", datetime(2026, 1, 1, 5, 30, tzinfo=UTC)),
        _event("evt-00000000", datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC)),
        _event("evt-99999999", datetime(2026, 1, 1, 12, tzinfo=UTC)),
    ]


def _expected_events() -> list[dict[str, Any]]:
    """The in-window fixture rows in emission order (timestamp, uuid)."""
    return [
        _expected(datetime(2026, 1, 1, 0, tzinfo=UTC), "evt-00000001"),
        _expected(datetime(2026, 1, 1, 5, 30, tzinfo=UTC), "evt-00000002"),
        _expected(datetime(2026, 1, 1, 8, 30, tzinfo=UTC), "evt-00000004"),
        _expected(datetime(2026, 1, 1, 11, 59, 59, 999999, tzinfo=UTC), "evt-00000003"),
    ]


def _fixture_active_users() -> list[list[Any]]:
    return [["2026-01-01", 42]]


class _FakeTransport:
    """Canned transport: records every request, replays the handler's responses."""

    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        request: dict[str, Any] = json.loads(body)
        self.calls.append((url, dict(headers), request))
        status, text = self._handler(url, request)
        return TransportResponse(status=status, body=text)


class _BrokenTransport:
    """A transport that fails like a refused connection."""

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        raise OSError("connection refused")


def _sql(request: dict[str, Any]) -> str:
    return str(request["query"]["query"])


def _is_active_users(request: dict[str, Any]) -> bool:
    return "GROUP BY event_date" in _sql(request)


def _ok(columns: list[str], results: list[list[Any]]) -> tuple[int, str]:
    return 200, json.dumps(
        {"query_status": "completed", "columns": columns, "results": results}
    )


def _handler(events: list[list[Any]], active_users: list[list[Any]]) -> Handler:
    """Serve both streams from fixed fixtures."""

    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url
        if _is_active_users(request):
            return _ok(ACTIVE_USERS_COLUMNS, active_users)
        return _ok(EVENT_COLUMNS, events)

    return handle


def _events_handler(columns: list[str], results: list[list[Any]]) -> Handler:
    """Serve an events response with arbitrary columns; empty active_users."""

    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url
        if _is_active_users(request):
            return _ok(ACTIVE_USERS_COLUMNS, [])
        return _ok(columns, results)

    return handle


def _page_handler(pages: list[list[list[Any]]]) -> Handler:
    """Serve successive events pages (for keyset pagination), then fail loudly."""
    remaining = iter(pages)

    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url
        if _is_active_users(request):
            return _ok(ACTIVE_USERS_COLUMNS, [])
        try:
            page = next(remaining)
        except StopIteration:
            raise AssertionError("unexpected extra events query") from None
        return _ok(EVENT_COLUMNS, page)

    return handle


def _fixed(status: int, text: str) -> Handler:
    """Always answer the same (status, body) — for error-path tests."""

    def handle(url: str, request: dict[str, Any]) -> tuple[int, str]:
        del url, request
        return status, text

    return handle


def _transport(handler: Handler | None = None) -> _FakeTransport:
    if handler is None:
        handler = _handler(_fixture_events(), _fixture_active_users())
    return _FakeTransport(handler)


def _connector(transport: _FakeTransport | None = None) -> PostHogConnector:
    return PostHogConnector(
        api_key=API_KEY,
        project_id=PROJECT_ID,
        host=HOST,
        transport=transport if transport is not None else _transport(),
    )


def _rows(connector: PostHogConnector, stream: str, window: ExtractWindow = WINDOW) -> list[dict[str, Any]]:
    return [
        row for batch in connector.extract(stream, window) for row in batch.to_pylist()
    ]


# --- configuration and streams (task 1.2) ------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_POSTHOG_API_KEY", "env-key")
    monkeypatch.setenv("BALT_POSTHOG_PROJECT_ID", "env-project")
    monkeypatch.setenv("BALT_POSTHOG_HOST", "https://eu.i.posthog.com")
    settings = PostHogSettings()  # no connector arguments involved
    assert settings.api_key == "env-key"
    assert settings.project_id == "env-project"
    assert settings.host == "https://eu.i.posthog.com"
    for field_name, variable in (
        ("api_key", "BALT_POSTHOG_API_KEY"),
        ("project_id", "BALT_POSTHOG_PROJECT_ID"),
        ("host", "BALT_POSTHOG_HOST"),
    ):
        description = PostHogSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_POSTHOG_API_KEY", "env-key")
    monkeypatch.setenv("BALT_POSTHOG_PROJECT_ID", "env-project")
    monkeypatch.setenv("BALT_POSTHOG_HOST", "https://eu.i.posthog.com")
    transport = _transport()
    connector = PostHogConnector(transport=transport)
    _rows(connector, "events")
    url, headers, _request = transport.calls[0]
    assert url == "https://eu.i.posthog.com/api/environments/env-project/query/"
    assert headers["Authorization"] == "Bearer env-key"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_POSTHOG_API_KEY", "env-key")
    monkeypatch.setenv("BALT_POSTHOG_PROJECT_ID", "env-project")
    monkeypatch.setenv("BALT_POSTHOG_HOST", "https://eu.i.posthog.com")
    transport = _transport()
    _rows(_connector(transport), "events")
    url, headers, _request = transport.calls[0]
    assert url == ENDPOINT  # constructor project/host win over the environment
    assert headers["Authorization"] == f"Bearer {API_KEY}"


def test_host_defaults_to_us_cloud() -> None:
    transport = _transport()
    connector = PostHogConnector(
        api_key=API_KEY, project_id=PROJECT_ID, transport=transport
    )
    _rows(connector, "events")
    url, _headers, _request = transport.calls[0]
    assert url == ENDPOINT


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"project_id": PROJECT_ID}, "BALT_POSTHOG_API_KEY"),
        ({"api_key": API_KEY}, "BALT_POSTHOG_PROJECT_ID"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = PostHogConnector(**config, transport=_transport(_fixed(500, "unused")))
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", WINDOW)


def test_streams_declares_both_specs() -> None:
    assert PostHogConnector().streams() == (EVENTS_SPEC, ACTIVE_USERS_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        PostHogConnector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)
    assert "'active_users'" in str(excinfo.value)


def test_stream_spec_rejects_non_utc_timestamp() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=pa.schema([pa.field("ts", pa.timestamp("us"))]))


# --- request construction (task 2.1) -----------------------------------------


def test_request_targets_query_api_with_bearer_and_hogql_kind() -> None:
    transport = _transport()
    _rows(_connector(transport), "events")
    url, headers, request = transport.calls[0]
    assert url == ENDPOINT
    assert headers["Authorization"] == f"Bearer {API_KEY}"
    assert headers["Content-Type"] == "application/json"
    assert request["query"]["kind"] == "HogQLQuery"
    assert _sql(request).startswith("SELECT uuid, timestamp, event")


# --- window mapping (task 2.2) -----------------------------------------------


def test_half_open_window_keeps_start_and_drops_end() -> None:
    events = [
        _event("evt-b", datetime(2026, 1, 1, 9, 59, tzinfo=UTC)),
        _event("evt-c", datetime(2026, 1, 1, 11, 59, tzinfo=UTC)),
        _event("evt-a", datetime(2026, 1, 1, 10, tzinfo=UTC)),
        _event("evt-d", datetime(2026, 1, 1, 12, tzinfo=UTC)),  # == end, dropped
    ]
    transport = _transport(_events_handler(EVENT_COLUMNS, events))
    rows = _rows(_connector(transport), "events", SUB_WINDOW)
    assert [row["timestamp"] for row in rows] == [
        datetime(2026, 1, 1, 10, tzinfo=UTC),
        datetime(2026, 1, 1, 11, 59, tzinfo=UTC),
    ]


def test_historical_window_is_independent_of_current_time() -> None:
    """Fixture rows sit on 2026-01-01 (past "now"); only in-window rows emit."""
    transport = _transport()
    rows = _rows(_connector(transport), "events")
    assert rows == _expected_events()
    sql = _sql(transport.calls[0][2])
    assert f"timestamp >= '{WINDOW.start.strftime('%Y-%m-%d %H:%M:%S.%f')}'" in sql
    assert f"timestamp < '{WINDOW.end.strftime('%Y-%m-%d %H:%M:%S.%f')}'" in sql
    upper = sql.upper()
    for token in ("NOW()", "TODAY()", "INTERVAL", "YESTERDAY(", "AGO("):
        assert token not in upper


def test_active_users_emits_exactly_the_windows_days() -> None:
    transport = _transport(
        _handler(
            [],
            [
                ["2026-01-03", 9],  # midnight == end, dropped
                ["2026-01-01", 7],
                ["2026-01-02", 5],
            ],
        )
    )
    rows = _rows(_connector(transport), "active_users", TWO_DAYS)
    assert rows == [
        {"event_date": date(2026, 1, 1), "active_users": 7},
        {"event_date": date(2026, 1, 2), "active_users": 5},
    ]
    sql = _sql(transport.calls[0][2])
    assert "timestamp >= '2026-01-01 00:00:00.000000'" in sql
    assert "timestamp < '2026-01-03 00:00:00.000000'" in sql


# --- keyset pagination (task 2.3) --------------------------------------------


def test_multi_page_window_emits_every_event_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(posthog_connector, "_PAGE_ROWS", 3)
    first_ts = datetime(2026, 1, 1, 1, tzinfo=UTC)
    second_ts = datetime(2026, 1, 1, 2, tzinfo=UTC)
    third_ts = datetime(2026, 1, 1, 3, tzinfo=UTC)
    pages = [
        [
            _event("evt-1", first_ts),
            _event("evt-2", first_ts),
            _event("evt-3", second_ts),
        ],  # full page -> cursor advances to second_ts
        [_event("evt-4", third_ts)],  # short page -> stop
    ]
    transport = _transport(_page_handler(pages))
    rows = _rows(_connector(transport), "events")
    assert [row["uuid"] for row in rows] == ["evt-1", "evt-2", "evt-3", "evt-4"]
    assert len(transport.calls) == 2
    cursor_sql = _sql(transport.calls[1][2])
    assert f"timestamp >= '{second_ts.strftime('%Y-%m-%d %H:%M:%S.%f')}'" in cursor_sql


def test_boundary_timestamp_events_are_deduplicated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(posthog_connector, "_PAGE_ROWS", 3)
    first_ts = datetime(2026, 1, 1, 1, tzinfo=UTC)
    second_ts = datetime(2026, 1, 1, 2, tzinfo=UTC)
    pages = [
        [
            _event("evt-1", first_ts),
            _event("evt-2", first_ts),
            _event("evt-3", second_ts),
        ],
        [  # evt-3 repeats at the inclusive cursor; evt-4 shares its timestamp
            _event("evt-3", second_ts),
            _event("evt-4", second_ts),
        ],
    ]
    transport = _transport(_page_handler(pages))
    rows = _rows(_connector(transport), "events")
    assert [row["uuid"] for row in rows] == ["evt-1", "evt-2", "evt-3", "evt-4"]


def test_full_page_with_no_new_rows_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(posthog_connector, "_PAGE_ROWS", 3)
    flood_ts = datetime(2026, 1, 1, 1, tzinfo=UTC)
    flood = [
        _event("evt-1", flood_ts),
        _event("evt-2", flood_ts),
        _event("evt-3", flood_ts),
    ]
    transport = _transport(_page_handler([flood, flood]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stalled"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_request_bodies_never_contain_offset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(posthog_connector, "_PAGE_ROWS", 2)
    pages = [
        [
            _event("evt-1", datetime(2026, 1, 1, 1, tzinfo=UTC)),
            _event("evt-2", datetime(2026, 1, 1, 2, tzinfo=UTC)),
        ],
        [_event("evt-3", datetime(2026, 1, 1, 3, tzinfo=UTC))],
    ]
    transport = _transport(_page_handler(pages))
    rows = _rows(_connector(transport), "events")
    assert [row["uuid"] for row in rows] == ["evt-1", "evt-2", "evt-3"]
    assert len(transport.calls) == 2
    for _url, _headers, request in transport.calls:
        assert "OFFSET" not in _sql(request).upper()


# --- projection and drift (task 2.4) -----------------------------------------


def test_extra_response_columns_are_ignored() -> None:
    columns = [*EVENT_COLUMNS, "person"]  # source gained a field after the spec
    events = [[*_event("evt-1", datetime(2026, 1, 1, 1, tzinfo=UTC)), "extra-person"]]
    transport = _transport(_events_handler(columns, events))
    batches = list(_connector(transport).extract("events", WINDOW))
    assert [batch.schema.equals(EVENTS_SCHEMA, check_metadata=False) for batch in batches] == [
        True
    ]
    assert batches[0].to_pylist() == [
        _expected(datetime(2026, 1, 1, 1, tzinfo=UTC), "evt-1")
    ]


def test_missing_declared_column_raises_with_zero_batches() -> None:
    columns = [name for name in EVENT_COLUMNS if name != "event"]
    events = [
        [
            "evt-1",
            "2026-01-01T01:00:00.000000Z",
            "user-1",
            "session-1",
            {"referrer": "https://example.com"},
        ]
    ]
    transport = _transport(_events_handler(columns, events))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'event'"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_row_missing_declared_value_raises_with_zero_batches() -> None:
    truncated = _event("evt-1", datetime(2026, 1, 1, 1, tzinfo=UTC))[:5]  # no properties
    transport = _transport(_events_handler(EVENT_COLUMNS, [truncated]))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'properties'"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_event_without_session_id_is_null() -> None:
    events = [_event("evt-1", datetime(2026, 1, 1, 1, tzinfo=UTC), session_id=None)]
    transport = _transport(_events_handler(EVENT_COLUMNS, events))
    rows = _rows(_connector(transport), "events")
    assert rows[0]["session_id"] is None


def test_properties_rendered_as_compact_sorted_json() -> None:
    events = [
        _event(
            "evt-1",
            datetime(2026, 1, 1, 1, tzinfo=UTC),
            properties={"b": 2, "a": 1},
        ),
        _event(
            "evt-2",
            datetime(2026, 1, 1, 2, tzinfo=UTC),
            properties='{"z": 26, "a": 1}',  # API returned a JSON string
        ),
    ]
    transport = _transport(_events_handler(EVENT_COLUMNS, events))
    rows = _rows(_connector(transport), "events")
    assert rows[0]["properties"] == '{"a":1,"b":2}'
    assert rows[1]["properties"] == '{"a":1,"z":26}'


# --- ordering and batching (task 2.5) ----------------------------------------


def test_deterministic_order_under_shuffled_input() -> None:
    second_ts = datetime(2026, 1, 1, 2, tzinfo=UTC)
    first_ts = datetime(2026, 1, 1, 1, tzinfo=UTC)
    events = [
        _event("evt-c", second_ts),
        _event("evt-b", first_ts),
        _event("evt-d", second_ts),
        _event("evt-a", first_ts),
    ]
    transport = _transport(_events_handler(EVENT_COLUMNS, events))
    rows = _rows(_connector(transport), "events")
    assert [row["uuid"] for row in rows] == ["evt-a", "evt-b", "evt-c", "evt-d"]


def test_batch_schemas_equal_spec_schema() -> None:
    transport = _transport()
    connector = _connector(transport)
    event_batches = list(connector.extract("events", WINDOW))
    user_batches = list(connector.extract("active_users", WINDOW))
    assert event_batches and user_batches
    assert all(
        batch.schema.equals(EVENTS_SPEC.schema, check_metadata=False)
        for batch in event_batches
    )
    assert all(
        batch.schema.equals(ACTIVE_USERS_SPEC.schema, check_metadata=False)
        for batch in user_batches
    )


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    transport = _transport()
    connector = _connector(transport)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 4, "active_users": 1}
    assert _rows(connector, "events") == _expected_events()
    assert _rows(connector, "active_users") == [
        {"event_date": date(2026, 1, 1), "active_users": 42}
    ]


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(_transport(_handler([], [])))
    assert list(connector.extract("events", WINDOW)) == []
    assert list(connector.extract("active_users", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0, "active_users": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(_transport())
    first = _rows(connector, "events") + _rows(connector, "active_users")
    second = _rows(connector, "events") + _rows(connector, "active_users")
    assert first == second
    assert first == _expected_events() + [
        {"event_date": date(2026, 1, 1), "active_users": 42}
    ]


@pytest.mark.parametrize(
    ("status", "body", "exception", "needle"),
    [
        (401, json.dumps({"detail": "Authentication failed."}), PostHogApiError, "401"),
        (
            403,
            json.dumps({"detail": "This endpoint requires the query:read scope."}),
            PostHogApiError,
            "query:read",
        ),
        (
            400,
            json.dumps({"detail": "LIMIT and OFFSET are not permitted for personal API keys"}),
            PostHogApiError,
            "OFFSET",
        ),
        (429, json.dumps({"detail": "rate limited"}), PostHogApiError, "429"),
        (500, "<html>bad gateway</html>", PostHogApiError, "500"),
        (200, "<html>not json</html>", ValueError, "JSON"),
        (200, json.dumps({"query_status": "processing"}), ValueError, "processing"),
        (200, json.dumps({"error": "malformed"}), ValueError, "results"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    status: int,
    body: str,
    exception: type[Exception],
    needle: str,
) -> None:
    """Case 4 — a failed payload raises with status/detail and emits zero batches."""
    transport = _transport(_fixed(status, body))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(exception, match=needle):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []
    assert transport.calls  # the request did reach the transport


def test_4_rate_limit_is_not_retried_in_place() -> None:
    transport = _transport(_fixed(429, json.dumps({"detail": "rate limited"})))
    with pytest.raises(PostHogApiError, match="429"):
        _connector(transport).extract("events", WINDOW)
    assert len(transport.calls) == 1


def test_4_transport_failure_becomes_connection_error() -> None:
    connector = PostHogConnector(
        api_key=API_KEY, project_id=PROJECT_ID, host=HOST, transport=_BrokenTransport()
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="connection refused"):
        emitted.extend(connector.extract("events", WINDOW))
    assert emitted == []


def test_5_schema_drift_extra_source_column_leaves_stream_unchanged() -> None:
    """Case 5a — a source column added after the spec never widens the stream."""
    columns = [*EVENT_COLUMNS, "new_source_field"]
    events = [[*_event("evt-1", datetime(2026, 1, 1, 1, tzinfo=UTC)), "brand-new"]]
    transport = _transport(_events_handler(columns, events))
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": 1, "active_users": 0}
    rows = _rows(_connector(_transport(_events_handler(columns, events))), "events")
    assert rows == [_expected(datetime(2026, 1, 1, 1, tzinfo=UTC), "evt-1")]


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    columns = [name for name in EVENT_COLUMNS if name != "distinct_id"]
    events = [
        [
            "evt-1",
            "2026-01-01T01:00:00.000000Z",
            "page_view",
            "session-1",
            {"referrer": "https://example.com"},
        ]
    ]
    transport = _transport(_events_handler(columns, events))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="declared field 'distinct_id'"):
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []

