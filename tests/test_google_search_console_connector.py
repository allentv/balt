"""Unit tests for the Google Search Console connector: checklist cases + drift.

All HTTP goes through the ``transport=`` seam: sanitized inline JSON pages
and canned Google error bodies — no network, no real credentials. The
fixtures mirror the Search Analytics response shape (``keys`` aligned with
the declared dimensions, click-descending row order, extra response fields).
"""

import io
import json
from collections.abc import Mapping
from datetime import date, datetime, timezone
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError

import pytest

from balt.connectors.google_search_console import (
    SEARCH_ANALYTICS_SPEC,
    GoogleSearchConsoleConnector,
    GoogleSearchConsoleSettings,
)
from balt.connectors.google_search_console.connector import GoogleSearchConsoleAPIError
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

UTC = timezone.utc

SITE_URL = "sc-domain:example.com"
ACCESS_TOKEN = "gsc-token"
_QUERY_URL = (
    "https://www.googleapis.com/webmasters/v3/sites/"
    "sc-domain%3Aexample.com/searchAnalytics/query"
)

# Two PT days, aligned to America/Los_Angeles midnight (PST, UTC-8: DST
# starts 2026-03-08): buckets for 2026-03-01 and 2026-03-02 are inside,
# the 2026-03-03 bucket starts exactly at `end`.
WINDOW = ExtractWindow(
    start=datetime(2026, 3, 1, 8, tzinfo=UTC),
    end=datetime(2026, 3, 3, 8, tzinfo=UTC),
)


def _row(
    query: str = "bali travel guide",
    *,
    day: str = "2026-03-01",
    page: str = "https://www.example.com/travel/bali",
    country: str = "USA",
    device: str = "DESKTOP",
    **metrics: Any,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "keys": [day, query, page, country, device],
        "clicks": 12.0,
        "impressions": 340.0,
        "ctr": 0.0353,
        "position": 4.2,
    }
    record.update(metrics)
    return record


ROWS: list[dict[str, Any]] = [
    _row(query="kiwi holiday", clicks=9.0),
    _row(query="bali travel guide", day="2026-03-02", clicks=25.0),
    _row(query="amalfi coast", day="2026-03-02", clicks=4.0),
    _row(query="alan walker set", impressions=1000.0),
]

# A full first page (rowLimit = 25,000) in API order: clicks descending and
# queries in reverse of the client's ascending sort order.
_FULL_PAGE: list[dict[str, Any]] = [
    _row(query=f"q{24_999 - i:05d}", clicks=25_000.0 - i) for i in range(25_000)
]


def _payload(rows: list[dict[str, Any]]) -> bytes:
    """One 200 response body, always carrying undeclared extra fields."""
    return json.dumps(
        {
            "rows": rows,
            "responseAggregationType": "byProperty",
            "metadata": {"totalRows": len(rows)},
        }
    ).encode()


def _google_error_body(code: int, status: str, message: str, reason: str) -> bytes:
    return json.dumps(
        {
            "error": {
                "code": code,
                "message": message,
                "status": status,
                "errors": [{"domain": "usageLimits", "reason": reason}],
            }
        }
    ).encode()


def _http_error(code: int, phrase: str, body: bytes) -> HTTPError:
    return HTTPError(_QUERY_URL, code, phrase, Message(), io.BytesIO(body))


class _FakeTransport:
    """Records every request and replays canned pages (or exceptions) in order."""

    def __init__(self, pages: list[bytes | Exception]) -> None:
        self.requests: list[dict[str, Any]] = []
        self._pages = list(pages)

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes) -> bytes:
        self.requests.append({"url": url, "headers": dict(headers), "body": body})
        if not self._pages:
            raise AssertionError(f"unexpected search analytics query: {url}")
        page = self._pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page


def _connector(
    transport: _FakeTransport, **kwargs: Any
) -> GoogleSearchConsoleConnector:
    """Connector over the fake transport with sanitized default credentials."""
    kwargs.setdefault("site_url", SITE_URL)
    kwargs.setdefault("access_token", ACCESS_TOKEN)
    return GoogleSearchConsoleConnector(transport=transport, **kwargs)


@pytest.fixture(autouse=True)
def _no_search_console_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in (
        "BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL",
        "BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN",
    ):
        monkeypatch.delenv(variable, raising=False)


# --- configuration (1.2) ----------------------------------------------------


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL", "sc-domain:env.test")
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport([_payload([])])
    list(GoogleSearchConsoleConnector(transport=transport).extract("search_analytics", WINDOW))
    request = transport.requests[0]
    assert request["url"] == (
        "https://www.googleapis.com/webmasters/v3/sites/"
        "sc-domain%3Aenv.test/searchAnalytics/query"
    )
    assert request["headers"]["Authorization"] == "Bearer env-token"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL", "sc-domain:env.test")
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport([_payload([])])
    connector = GoogleSearchConsoleConnector(
        site_url="sc-domain:ctor.test",
        access_token="ctor-token",
        transport=transport,
    )
    list(connector.extract("search_analytics", WINDOW))
    request = transport.requests[0]
    assert "sc-domain%3Actor.test" in request["url"]
    assert request["headers"]["Authorization"] == "Bearer ctor-token"


def test_missing_site_url_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL"):
        GoogleSearchConsoleConnector(access_token="token").extract(
            "search_analytics", WINDOW
        )


def test_missing_access_token_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN"):
        GoogleSearchConsoleConnector(site_url=SITE_URL).extract("search_analytics", WINDOW)


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL", "sc-domain:env.test")
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN", "env-token")
    settings = GoogleSearchConsoleSettings()
    assert settings.site_url == "sc-domain:env.test"
    assert settings.access_token == "env-token"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, env_var in (
        ("site_url", "BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL"),
        ("access_token", "BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN"),
    ):
        description = GoogleSearchConsoleSettings.model_fields[field_name].description
        assert description is not None, field_name
        assert env_var in description


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match=r"unknown stream 'pages'.*search_analytics"):
        GoogleSearchConsoleConnector().extract("pages", WINDOW)


# --- request construction (2.1) ---------------------------------------------


def test_request_url_auth_and_boundary_dates_reach_transport() -> None:
    transport = _FakeTransport([_payload([])])
    list(_connector(transport).extract("search_analytics", WINDOW))
    request = transport.requests[0]
    assert request["url"] == _QUERY_URL  # sc-domain: percent-encoded into the path
    assert request["headers"]["Authorization"] == "Bearer gsc-token"
    body = json.loads(request["body"])
    assert body["startDate"] == "2026-03-01"  # PT calendar date of window.start
    assert body["endDate"] == "2026-03-03"  # PT calendar date of window.end
    assert body["dimensions"] == ["date", "query", "page", "country", "device"]
    assert body["rowLimit"] == 25000
    assert body["startRow"] == 0


def test_url_prefix_site_is_percent_encoded_in_path() -> None:
    transport = _FakeTransport([_payload([])])
    connector = _connector(transport, site_url="https://www.example.com/")
    list(connector.extract("search_analytics", WINDOW))
    assert transport.requests[0]["url"] == (
        "https://www.googleapis.com/webmasters/v3/sites/"
        "https%3A%2F%2Fwww.example.com%2F/searchAnalytics/query"
    )


def test_window_bounds_convert_to_pt_calendar_dates() -> None:
    # 2026-03-02 06:00 UTC is still 2026-03-01 22:00 in PST: the request must
    # carry the PT dates, not the UTC ones.
    window = ExtractWindow(
        start=datetime(2026, 3, 2, 6, tzinfo=UTC),
        end=datetime(2026, 3, 3, 6, tzinfo=UTC),
    )
    transport = _FakeTransport([_payload([])])
    list(_connector(transport).extract("search_analytics", window))
    body = json.loads(transport.requests[0]["body"])
    assert body["startDate"] == "2026-03-01"
    assert body["endDate"] == "2026-03-02"


# --- window semantics + projection (2.2, 2.3) -------------------------------


def test_boundary_buckets_at_start_kept_at_end_dropped() -> None:
    boundary_rows = [
        _row(query="before-start", day="2026-02-28"),
        _row(query="at-start", day="2026-03-01"),
        _row(query="inside", day="2026-03-02"),
        _row(query="at-end", day="2026-03-03"),
    ]
    transport = _FakeTransport([_payload(boundary_rows)])
    batches = list(_connector(transport).extract("search_analytics", WINDOW))
    emitted = [record["query"] for batch in batches for record in batch.to_pylist()]
    assert emitted == ["at-start", "inside"]


def test_consecutive_windows_emit_each_date_exactly_once() -> None:
    rows = [
        _row(query="first", day="2026-03-01"),
        _row(query="second", day="2026-03-02"),
        _row(query="third", day="2026-03-03"),
    ]

    def dates_in(window: ExtractWindow) -> list[str]:
        transport = _FakeTransport([_payload(rows)])
        batches = list(_connector(transport).extract("search_analytics", window))
        return sorted(
            record["event_date"].isoformat()
            for batch in batches
            for record in batch.to_pylist()
        )

    for day in range(1, 4):
        window = ExtractWindow(
            start=datetime(2026, 3, day, 8, tzinfo=UTC),
            end=datetime(2026, 3, day + 1, 8, tzinfo=UTC),
        )
        assert dates_in(window) == [f"2026-03-0{day}"]


def test_typed_values_reach_the_batch_exactly() -> None:
    record = _row(day="2026-03-01", clicks=3.0, impressions=45.0, ctr=0.0667, position=7.5)
    transport = _FakeTransport([_payload([record])])
    batches = list(_connector(transport).extract("search_analytics", WINDOW))
    assert len(batches) == 1
    [row] = batches[0].to_pylist()
    assert row["event_date"] == date(2026, 3, 1)
    assert row["clicks"] == 3.0
    assert row["impressions"] == 45.0
    assert row["ctr"] == 0.0667
    assert row["position"] == 7.5


def test_misaligned_keys_raise_naming_dimension_with_zero_batches() -> None:
    record = _row()
    record["keys"] = record["keys"][:3]  # drops `country` and `device`
    transport = _FakeTransport([_payload([record])])
    batches = []
    with pytest.raises(
        ValueError, match=r"stream 'search_analytics'.*missing dimension 'country'"
    ):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_record_level_sparsity_emits_null() -> None:
    with_position = _row(query="with-position")
    without_position = _row(query="without-position")
    del without_position["position"]
    transport = _FakeTransport([_payload([with_position, without_position])])
    batches = list(_connector(transport).extract("search_analytics", WINDOW))
    rows = [record for batch in batches for record in batch.to_pylist()]
    assert [row["position"] for row in rows] == [4.2, None]


# --- pagination + ordering (2.2) --------------------------------------------


def test_multi_page_pagination_emits_all_rows_in_sorted_order() -> None:
    tail = [_row(query="aardvark"), _row(query="zebra")]
    transport = _FakeTransport([_payload(_FULL_PAGE), _payload(tail)])
    batches = list(_connector(transport).extract("search_analytics", WINDOW))
    emitted = [record["query"] for batch in batches for record in batch.to_pylist()]
    # Ascending by (event_date, query, ...) across pages, each row exactly once,
    # despite the API serving clicks-descending, reverse-query order.
    assert emitted == ["aardvark", *(f"q{i:05d}" for i in range(25_000)), "zebra"]
    assert len(batches) == 3  # 25,003 rows in 10,000-row batches
    first, second = transport.requests
    assert json.loads(first["body"])["startRow"] == 0
    assert json.loads(second["body"])["startRow"] == 25000


# --- failure translation (3.1, 3.2) -----------------------------------------


def test_quota_exceeded_raises_with_quota_context() -> None:
    error = _http_error(
        403,
        "Forbidden",
        _google_error_body(
            403,
            "FORBIDDEN",
            "Quota exceeded for quota metric 'Requests' and limit 'Requests per minute'.",
            "quotaExceeded",
        ),
    )
    transport = _FakeTransport([error])
    batches = []
    with pytest.raises(GoogleSearchConsoleAPIError, match=r"HTTP 403.*quotaExceeded"):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_invalid_token_401_raises_with_status_and_reason() -> None:
    error = _http_error(
        401,
        "Unauthorized",
        _google_error_body(
            401,
            "UNAUTHENTICATED",
            "Request had invalid authentication credentials. Expected OAuth 2 access token.",
            "invalid",
        ),
    )
    transport = _FakeTransport([error])
    batches = []
    with pytest.raises(
        GoogleSearchConsoleAPIError,
        match=r"HTTP 401.*Google status UNAUTHENTICATED; reason invalid",
    ):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_missing_scope_403_raises_with_reported_reason() -> None:
    error = _http_error(
        403,
        "Forbidden",
        _google_error_body(
            403,
            "PERMISSION_DENIED",
            "The caller does not have the required webmasters.readonly permission.",
            "authError",
        ),
    )
    transport = _FakeTransport([error])
    batches = []
    with pytest.raises(
        GoogleSearchConsoleAPIError,
        match=r"HTTP 403.*required webmasters.readonly.*reason authError",
    ):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_non_json_error_body_carries_status_endpoint_and_snippet() -> None:
    transport = _FakeTransport([_http_error(502, "Bad Gateway", b"<html>Bad Gateway</html>")])
    batches = []
    with pytest.raises(
        GoogleSearchConsoleAPIError,
        match=r"searchAnalytics/query.*HTTP 502.*not JSON.*<html>Bad Gateway</html>",
    ):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_malformed_json_raises_value_error_with_zero_batches() -> None:
    transport = _FakeTransport([b"<html>gateway error</html>"])
    batches = []
    with pytest.raises(ValueError, match="not valid JSON"):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_non_object_payload_raises_value_error() -> None:
    transport = _FakeTransport([b'"just a string"'])
    batches = []
    with pytest.raises(ValueError, match="must be a JSON object"):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport([URLError("connection refused")])
    batches = []
    with pytest.raises(ConnectionError, match="searchAnalytics/query"):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []


def test_failed_second_page_emits_no_batches() -> None:
    error = _http_error(503, "Service Unavailable", b"<html>backend failed</html>")
    transport = _FakeTransport([_payload(_FULL_PAGE), error])
    batches = []
    with pytest.raises(GoogleSearchConsoleAPIError, match=r"HTTP 503"):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []  # the successful first page never reaches the output


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_populated_window_passes_contract() -> None:
    transport = _FakeTransport([_payload(ROWS)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"search_analytics": len(ROWS)}


def test_empty_window_yields_valid_zero_row_stream() -> None:
    transport = _FakeTransport([_payload([])])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"search_analytics": 0}
    fresh = _FakeTransport([_payload([])])
    assert list(_connector(fresh).extract("search_analytics", WINDOW)) == []


def test_idempotent_rerun_emits_identical_batches() -> None:
    def run() -> list[list[dict[str, Any]]]:
        transport = _FakeTransport([_payload(ROWS)])
        return [
            batch.to_pylist()
            for batch in _connector(transport).extract("search_analytics", WINDOW)
        ]

    first, second = run(), run()
    assert first == second
    assert [record["query"] for record in first[0]] == [
        "alan walker set",
        "kiwi holiday",
        "amalfi coast",
        "bali travel guide",
    ]


def test_undeclared_response_fields_leave_stream_unchanged() -> None:
    record = _row()
    record["customScore"] = 9  # undeclared field on a row
    transport = _FakeTransport([_payload([record])])  # + top-level extras in _payload
    batches = list(_connector(transport).extract("search_analytics", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(SEARCH_ANALYTICS_SPEC.schema, check_metadata=False)
    for dropped in ("customScore", "responseAggregationType", "metadata"):
        assert dropped not in batches[0].schema.names


def test_missing_declared_field_drift_raises_with_zero_batches() -> None:
    record = _row()
    del record["position"]
    transport = _FakeTransport([_payload([record])])
    batches = []
    with pytest.raises(
        ValueError, match=r"stream 'search_analytics': declared field 'position'"
    ):
        for batch in _connector(transport).extract("search_analytics", WINDOW):
            batches.append(batch)
    assert batches == []
