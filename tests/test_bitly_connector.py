"""Unit tests for the Bitly connector: AGENTS.md's five mandated cases.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
fixtures and canned ``(status, body)`` pairs, no network, no real credentials.
Covers configuration precedence, window → request mapping (day-granularity
clicks, epoch guard bounds on links), pagination, spec-driven projection,
deterministic ordering, and every documented failure path with zero batches.
"""

import json
import math
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pytest

from balt.connectors.bitly import (
    CLICKS_SPEC,
    LINKS_SPEC,
    BitlyConnector,
    BitlySettings,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
GROUP_GUID = "b1234567890"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)

#: Click buckets covering both in-window days, the out-of-window predecessor,
#: and the inclusive end day the request bounds may return.
CLICK_DATA: list[dict[str, Any]] = [
    {"ts": "2025-12-31", "count": 7, "gb_clicks": 7},  # before window
    {"ts": "2026-01-01", "count": 10, "gb_clicks": 10},  # undeclared key dropped
    {"ts": "2026-01-02", "count": 20},
    {"ts": "2026-01-03", "count": 30},  # inclusive end-day bound: must be dropped
]

CLICK_ROWS: list[dict[str, Any]] = [
    {"day": datetime(2026, 1, 1, tzinfo=UTC), "clicks": 10, "event_date": date(2026, 1, 1)},
    {"day": datetime(2026, 1, 2, tzinfo=UTC), "clicks": 20, "event_date": date(2026, 1, 2)},
]


def _link_row(link_id: str, created_at: str, **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": link_id,
        "link": f"https://bit.ly/{link_id}",
        "long_url": "https://example.com/landing",
        "title": "Landing",
        "archived": False,
        "created_at": created_at,
        "created_by": "gate-user",
        "tags": ["tag-a"],
        # Undeclared response fields: must be dropped by projection.
        "client_id": "c-123",
        "custom_bitlinks": [],
        "deeplinks": [],
    }
    record.update(overrides)
    return record


#: Link rows spanning both in-window days plus the two boundaries a guarded
#: server-side prefilter may still return.
LINK_DATA: list[dict[str, Any]] = [
    _link_row("aaa", "2026-01-02T09:00:00+00:00"),
    _link_row("bbb", "2026-01-01T05:00:00+00:00"),
    _link_row("ccc", "2026-01-02T10:00:00+00:00"),
    _link_row("old", "2025-12-31T23:00:00+00:00"),  # before window
    _link_row("edge", "2026-01-03T00:00:00+00:00"),  # == window.end: half-open drop
]

# ccc omits title/created_by/tags: absent -> NULL/NULL/"[]".
del LINK_DATA[2]["title"]
del LINK_DATA[2]["created_by"]
del LINK_DATA[2]["tags"]

LINK_ROWS: list[dict[str, Any]] = [
    {
        "id": "bbb",
        "link": "https://bit.ly/bbb",
        "long_url": "https://example.com/landing",
        "title": "Landing",
        "created_at": datetime(2026, 1, 1, 5, tzinfo=UTC),
        "archived": False,
        "created_by": "gate-user",
        "tags": '["tag-a"]',
        "event_date": date(2026, 1, 1),
    },
    {
        "id": "aaa",
        "link": "https://bit.ly/aaa",
        "long_url": "https://example.com/landing",
        "title": "Landing",
        "created_at": datetime(2026, 1, 2, 9, tzinfo=UTC),
        "archived": False,
        "created_by": "gate-user",
        "tags": '["tag-a"]',
        "event_date": date(2026, 1, 2),
    },
    {
        "id": "ccc",
        "link": "https://bit.ly/ccc",
        "long_url": "https://example.com/landing",
        "title": None,
        "created_at": datetime(2026, 1, 2, 10, tzinfo=UTC),
        "archived": False,
        "created_by": None,
        "tags": "[]",
        "event_date": date(2026, 1, 2),
    },
]


def _clicks_body(data: list[dict[str, Any]]) -> bytes:
    return json.dumps(
        {
            "unit": "day",
            "units": 4,
            "unit_reference": "2026-01-03T00:00:00+0000",
            "data": data,
        }
    ).encode()


def _links_body(
    links: list[dict[str, Any]], search_after: str | None = None
) -> bytes:
    pagination: dict[str, Any] = {"next": None, "size": 100}
    if search_after is not None:
        pagination["search_after"] = search_after
    return json.dumps({"links": links, "pagination": pagination}).encode()


class _FakeTransport:
    """Routes canned ``(status, body)`` pairs (or exceptions) by endpoint."""

    def __init__(
        self,
        *,
        clicks: list[tuple[int, bytes] | Exception] | None = None,
        links: list[tuple[int, bytes] | Exception] | None = None,
    ) -> None:
        self.requests: list[dict[str, str]] = []
        # Defaulted streams replay their one empty payload indefinitely;
        # explicitly queued streams are strict (an extra call is an error).
        self._strict = {"clicks": clicks is not None, "links": links is not None}
        self._clicks = list(clicks) if clicks is not None else [(200, _clicks_body([]))]
        self._links = list(links) if links is not None else [(200, _links_body([]))]

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, **dict(headers)})
        if "/clicks" in url:
            stream = "clicks"
            queue = self._clicks
        elif "/bitlinks" in url:
            stream = "links"
            queue = self._links
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        if not queue:
            raise AssertionError(f"unexpected transport call: {url}")
        page = queue[0] if not self._strict[stream] else queue.pop(0)
        if isinstance(page, Exception):
            if not self._strict[stream]:
                raise AssertionError(f"cannot replay an error for {url}")
            raise page
        return page


def _connector(transport: _FakeTransport | None = None) -> BitlyConnector:
    return BitlyConnector(
        TOKEN,
        GROUP_GUID,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _queries(transport: _FakeTransport, path: str) -> list[dict[str, list[str]]]:
    return [
        parse_qs(urlsplit(request["url"]).query)
        for request in transport.requests
        if path in request["url"]
    ]


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_bitly_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_BITLY_ACCESS_TOKEN", "BALT_BITLY_GROUP_GUID"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BITLY_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_BITLY_GROUP_GUID", "env-group")
    settings = BitlySettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.group_guid == "env-group"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, variable in (
        ("access_token", "BALT_BITLY_ACCESS_TOKEN"),
        ("group_guid", "BALT_BITLY_GROUP_GUID"),
    ):
        description = BitlySettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BITLY_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_BITLY_GROUP_GUID", "env-group")
    settings = BitlySettings()
    assert settings.access_token == "env-token"
    assert settings.group_guid == "env-group"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_BITLY_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_BITLY_GROUP_GUID", "env-group")
    settings = BitlySettings(access_token="ctor-token", group_guid="ctor-group")
    assert settings.access_token == "ctor-token"
    assert settings.group_guid == "ctor-group"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"group_guid": GROUP_GUID}, "BALT_BITLY_ACCESS_TOKEN"),
        ({"access_token": TOKEN}, "BALT_BITLY_GROUP_GUID"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = BitlyConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("clicks", WINDOW)


def test_streams_declare_clicks_and_links() -> None:
    assert _connector().streams() == (CLICKS_SPEC, LINKS_SPEC)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'clicks'" in str(excinfo.value)
    assert "'links'" in str(excinfo.value)


# --- request construction (2.1) ---------------------------------------------


def test_clicks_request_carries_auth_endpoint_and_window_bounds() -> None:
    transport = _FakeTransport(clicks=[(200, _clicks_body([]))])
    list(_connector(transport).extract("clicks", WINDOW))
    assert len(transport.requests) == 1
    request = transport.requests[0]
    assert request["url"].startswith(
        f"https://api-ssl.bitly.com/v4/groups/{GROUP_GUID}/clicks?"
    )
    assert request["Authorization"] == f"Bearer {TOKEN}"
    query = parse_qs(urlsplit(request["url"]).query)
    assert query["unit"] == ["day"]
    # Inclusive day bounds: (2026-01-03 - 2026-01-01).days + 2 guard days.
    assert query["units"] == ["4"]
    # unit_reference is derived from window.end — never the wall clock — and
    # URL-encoded per the API docs (+ -> %2B, : -> %3A).
    assert query["unit_reference"] == ["2026-01-03T00:00:00+0000"]
    assert "unit_reference=2026-01-03T00%3A00%3A00%2B0000" in request["url"]


def test_clicks_request_historical_window_independent_of_current_time() -> None:
    past = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 3, tzinfo=UTC),
    )
    transport = _FakeTransport(clicks=[(200, _clicks_body([]))])
    list(_connector(transport).extract("clicks", past))
    query = _queries(transport, "/clicks")[0]
    assert query["unit_reference"] == ["2025-06-03T00:00:00+0000"]
    assert query["units"] == ["4"]


def test_links_request_carries_guard_bounds_and_page_size() -> None:
    transport = _FakeTransport(links=[(200, _links_body([]))])
    list(_connector(transport).extract("links", WINDOW))
    request = transport.requests[0]
    assert request["url"].startswith(
        f"https://api-ssl.bitly.com/v4/groups/{GROUP_GUID}/bitlinks?"
    )
    query = parse_qs(urlsplit(request["url"]).query)
    assert query["size"] == ["100"]
    assert query["created_after"] == [str(math.floor(WINDOW.start.timestamp()) - 1)]
    assert query["created_before"] == [str(math.ceil(WINDOW.end.timestamp()) + 1)]


# --- clicks window semantics (2.2) ------------------------------------------


def test_clicks_half_open_filter_keeps_boundary_days_only() -> None:
    transport = _FakeTransport(clicks=[(200, _clicks_body(CLICK_DATA))])
    rows = _emitted(list(_connector(transport).extract("clicks", WINDOW)))
    assert rows == CLICK_ROWS  # end day 2026-01-03 and 2025-12-31 dropped


def test_clicks_sub_day_window_emits_no_synthesized_row() -> None:
    sub_day = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    transport = _FakeTransport(clicks=[(200, _clicks_body(CLICK_DATA))])
    rows = list(_connector(transport).extract("clicks", sub_day))
    assert rows == []  # no bucket midnight inside a same-day window
    query = _queries(transport, "/clicks")[0]
    assert query["units"] == ["2"]  # (0 days).days + 2 guard days


def test_clicks_rows_sorted_by_ascending_day() -> None:
    shuffled = [CLICK_DATA[2], CLICK_DATA[0], CLICK_DATA[1]]
    transport = _FakeTransport(clicks=[(200, _clicks_body(shuffled))])
    rows = _emitted(list(_connector(transport).extract("clicks", WINDOW)))
    assert [row["day"] for row in rows] == [
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 2, tzinfo=UTC),
    ]


@pytest.mark.parametrize("bad_ts", ["not-a-day", "", 1767225600, "01-01-2026"])
def test_clicks_malformed_ts_raises_with_zero_batches(bad_ts: Any) -> None:
    transport = _FakeTransport(
        clicks=[(200, _clicks_body([{"ts": bad_ts, "count": 1}]))]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        emitted.extend(_connector(transport).extract("clicks", WINDOW))
    assert emitted == []


def test_spec_2_7_clicks_missing_count_raises_naming_field_with_zero_batches() -> None:
    transport = _FakeTransport(
        clicks=[(200, _clicks_body([{"ts": "2026-01-01"}]))]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="count"):
        emitted.extend(_connector(transport).extract("clicks", WINDOW))
    assert emitted == []


def test_clicks_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.bitly.connector._BATCH_ROWS", 2)
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 6, tzinfo=UTC),
    )
    data = [{"ts": f"2026-01-0{day}", "count": day} for day in range(1, 6)]
    transport = _FakeTransport(clicks=[(200, _clicks_body(data))])
    batches = list(_connector(transport).extract("clicks", window))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(
        batch.schema.equals(CLICKS_SPEC.schema, check_metadata=False)
        for batch in batches
    )


# --- links window semantics + pagination (2.3) ------------------------------


def test_links_filter_sort_and_projection() -> None:
    transport = _FakeTransport(links=[(200, _links_body(LINK_DATA))])
    rows = _emitted(list(_connector(transport).extract("links", WINDOW)))
    assert rows == LINK_ROWS  # sorted by (created_at, id); boundaries dropped


def test_links_pagination_follows_search_after_until_exhausted() -> None:
    first = [_link_row("bbb", "2026-01-01T05:00:00+00:00")]
    second = [_link_row("aaa", "2026-01-02T09:00:00+00:00")]
    transport = _FakeTransport(
        links=[
            (200, _links_body(first, search_after="token-1")),
            (200, _links_body(second)),  # no token: pagination stops
        ]
    )
    rows = _emitted(list(_connector(transport).extract("links", WINDOW)))
    assert [row["id"] for row in rows] == ["bbb", "aaa"]
    assert len(_queries(transport, "/bitlinks")) == 2
    assert _queries(transport, "/bitlinks")[1].get("search_after") == ["token-1"]


def test_links_failed_later_page_raises_with_zero_batches() -> None:
    transport = _FakeTransport(
        links=[
            (200, _links_body([_link_row("bbb", "2026-01-01T05:00:00+00:00")],
                              search_after="token-1")),
            (500, b"Internal Server Error"),
        ]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        emitted.extend(_connector(transport).extract("links", WINDOW))
    assert emitted == []


def test_links_missing_declared_field_raises_with_zero_batches() -> None:
    broken = _link_row("aaa", "2026-01-01T05:00:00+00:00")
    del broken["id"]
    transport = _FakeTransport(links=[(200, _links_body([broken]))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="'id'"):
        emitted.extend(_connector(transport).extract("links", WINDOW))
    assert emitted == []


def test_spec_2_6_links_added_response_field_leaves_stream_unchanged() -> None:
    transport = _FakeTransport(links=[(200, _links_body(LINK_DATA))])
    batches = list(_connector(transport).extract("links", WINDOW))
    rows = _emitted(batches)
    assert set(rows[0]) == set(LINKS_SPEC.schema.names)
    assert set(rows[0]) != set(LINK_DATA[0])  # undeclared keys dropped


def test_spec_2_8_unrepresentable_value_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # SPEC 2.8: a source value that cannot be represented in the declared
    # Arrow type (text into int64) must make extract raise rather than emit
    # batches whose column types differ from StreamSpec.schema. The row
    # source is monkeypatched past the connector's parse-layer checks so the
    # Arrow schema contract itself is the enforcement under test.
    unrepresentable = [
        {
            "day": datetime(2026, 1, 1, tzinfo=UTC),
            "clicks": "not-an-integer",  # declared int64
            "event_date": date(2026, 1, 1),
        }
    ]

    def _unrepresentable(*_args: object, **_kwargs: object) -> list[dict[str, Any]]:
        return list(unrepresentable)

    monkeypatch.setattr(
        "balt.connectors.bitly.connector._fetch_clicks", _unrepresentable
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(pa.ArrowInvalid, match="int64"):
        emitted.extend(_connector().extract("clicks", WINDOW))
    assert emitted == []


# --- failure translation (3.1) ----------------------------------------------


def test_http_401_with_bitly_payload_raises_permission_error() -> None:
    body = json.dumps(
        {
            "message": "INVALID_ARG_ACCESS_TOKEN",
            "description": "The access token is invalid.",
        }
    ).encode()
    transport = _FakeTransport(clicks=[(401, body)])
    with pytest.raises(PermissionError) as excinfo:
        list(_connector(transport).extract("clicks", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert "/clicks" in message
    assert "INVALID_ARG_ACCESS_TOKEN" in message
    assert "The access token is invalid." in message


def test_http_402_plan_gate_surfaces_status() -> None:
    body = json.dumps({"message": "UPGRADE_REQUIRED", "description": "Upgrade required."}).encode()
    transport = _FakeTransport(clicks=[(402, body)])
    with pytest.raises(RuntimeError, match="HTTP 402"):
        list(_connector(transport).extract("clicks", WINDOW))


def test_http_failure_includes_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport(links=[(503, b"  Service   Unavailable  ")])
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("links", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 503" in message
    assert "/bitlinks" in message
    assert "Service Unavailable" in message


def test_malformed_json_body_raises_parse_error() -> None:
    transport = _FakeTransport(clicks=[(200, b"<html>gateway error</html>")])
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("clicks", WINDOW))


def test_unexpected_json_structure_raises_describing_parse_failure() -> None:
    transport = _FakeTransport(clicks=[(200, b'"just a string"')])
    with pytest.raises(ValueError, match="expected JSON object"):
        list(_connector(transport).extract("clicks", WINDOW))


def test_clicks_payload_without_data_list_raises() -> None:
    transport = _FakeTransport(clicks=[(200, b'{"unit": "day"}')])
    with pytest.raises(ValueError, match="'data' list"):
        list(_connector(transport).extract("clicks", WINDOW))


def test_links_payload_without_links_list_raises() -> None:
    transport = _FakeTransport(links=[(200, b'{"pagination": {}}')])
    with pytest.raises(ValueError, match="'links' list"):
        list(_connector(transport).extract("links", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport(clicks=[URLError("dns failure")])
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("clicks", WINDOW))


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----


def test_1_populated_window_passes_contract() -> None:
    """Case 1 — populated window matches spec.schema for both streams."""
    transport = _FakeTransport(
        clicks=[(200, _clicks_body(CLICK_DATA))],
        links=[(200, _links_body(LINK_DATA))],
    )
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"clicks": len(CLICK_ROWS), "links": len(LINK_ROWS)}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers empty payloads
    assert list(connector.extract("clicks", WINDOW)) == []
    assert list(connector.extract("links", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"clicks": 0, "links": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the same ExtractWindow yields identical batches."""
    transport = _FakeTransport(
        clicks=[(200, _clicks_body(CLICK_DATA)), (200, _clicks_body(CLICK_DATA))],
        links=[(200, _links_body(LINK_DATA)), (200, _links_body(LINK_DATA))],
    )
    connector = _connector(transport)
    for stream in ("clicks", "links"):
        first = [batch.to_pylist() for batch in connector.extract(stream, WINDOW)]
        second = [batch.to_pylist() for batch in connector.extract(stream, WINDOW)]
        assert first == second
        if stream == "clicks":
            assert [row for batch in first for row in batch] == CLICK_ROWS


@pytest.mark.parametrize(
    ("stream", "body", "needle"),
    [
        ("clicks", b"<html>not json</html>", "not valid JSON"),
        ("clicks", b'{"unit": "day"}', "'data' list"),
        ("links", b'{"links": [{', "not valid JSON"),
        ("links", b'{"pagination": {}}', "'links' list"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    stream: str, body: bytes, needle: str
) -> None:
    """Case 4 — a failed response raises and emits zero batches."""
    transport = (
        _FakeTransport(clicks=[(200, body)])
        if stream == "clicks"
        else _FakeTransport(links=[(200, body)])
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract(stream, WINDOW))
    assert emitted == []


def test_4_error_handling_http_failure_raises_with_zero_batches() -> None:
    """Case 4 — an HTTP-level failure raises and emits zero batches."""
    transport = _FakeTransport(clicks=[(401, b'{"message": "bad token"}')])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError, match="HTTP 401"):
        emitted.extend(_connector(transport).extract("clicks", WINDOW))
    assert emitted == []


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills."""
    broken = dict(LINK_DATA[0])
    del broken["long_url"]
    transport = _FakeTransport(links=[(200, _links_body([broken]))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="'long_url'"):
        emitted.extend(_connector(transport).extract("links", WINDOW))
    assert emitted == []


def test_5_schema_drift_added_column_leaves_stream_unchanged() -> None:
    """Case 5 — an undeclared source field never widens the declared schema."""
    transport = _FakeTransport(
        clicks=[(200, _clicks_body(CLICK_DATA))],
        links=[(200, _links_body(LINK_DATA))],
    )
    for spec in (CLICKS_SPEC, LINKS_SPEC):
        batches = list(_connector(transport).extract(spec.name, WINDOW))
        assert batches
        for batch in batches:
            assert batch.schema.equals(spec.schema, check_metadata=False)
