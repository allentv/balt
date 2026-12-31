"""Unit tests for the Confluence connector: checklist cases + drift scenarios.

Both endpoints are reached only through the injectable transport seam, so
every response is a sanitized inline fixture and no network is involved. The
transport routes on the request URL: the CQL query picks the ``pages`` or
``blogposts`` route, the v2 listing picks ``spaces``. The four-case checklist
(populated / empty / idempotent / error) is joined by the fifth schema-drift
case from AGENTS.md.
"""

import base64
import json
import urllib.error
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.confluence import (
    BLOGPOSTS_SPEC,
    PAGES_SPEC,
    SPACES_SPEC,
    ConfluenceConnector,
    ConfluenceSettings,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://example.atlassian.net"
EMAIL = "bot@example.com"
API_TOKEN = "sanitized-confluence-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

# ±24 h margin around [10:00, 12:00), floored/ceiled to whole minutes.
EXPECTED_CQL_PAGES = (
    'type = page AND lastmodified >= "2025-12-31 10:00" '
    'AND lastmodified < "2026-01-02 12:00" ORDER BY lastmodified asc'
)


def _basic(email: str, token: str) -> str:
    return "Basic " + base64.b64encode(f"{email}:{token}".encode()).decode("ascii")


def _result(
    content_id: str,
    last_modified: str,
    *,
    content_type: str = "page",
    **overrides: Any,
) -> dict[str, Any]:
    """One sanitized search result row; ``overrides`` replace declared defaults."""
    result: dict[str, Any] = {
        "content": {"id": content_id, "type": content_type, "status": "current"},
        "title": f"Title {content_id}",
        "url": f"/wiki/spaces/DEV/pages/{content_id}",
        "lastModified": last_modified,
        "space": {"key": "DEV", "name": "Development"},
        # undeclared extras the connector must drop:
        "excerpt": "Sanitized excerpt",
        "entityType": "com.atlassian.confluence.extends.content",
        "score": 1.0,
    }
    result.update(overrides)
    return result


def _search_page(
    results: list[dict[str, Any]], *, next_link: str | None = None
) -> tuple[int, str]:
    body: dict[str, Any] = {
        "results": results,
        "size": len(results),
        "_links": {"base": BASE_URL},
    }
    if next_link is not None:
        body["_links"]["next"] = next_link
    return 200, json.dumps(body)


def _space(space_id: str, created_at: str, **overrides: Any) -> dict[str, Any]:
    space: dict[str, Any] = {
        "id": space_id,
        "key": f"SP{space_id}",
        "name": f"Space {space_id}",
        "type": "global",
        "status": "current",
        "createdAt": created_at,
        # undeclared extras the connector must drop:
        "authorId": "900000:00000000-0000-0000-0000-000000000000",
        "_links": {"self": f"/wiki/api/v2/spaces/{space_id}"},
    }
    space.update(overrides)
    return space


def _spaces_page(
    spaces: list[dict[str, Any]], *, next_link: str | None = None
) -> tuple[int, str]:
    body: dict[str, Any] = {"results": spaces, "_links": {"base": BASE_URL}}
    if next_link is not None:
        body["_links"]["next"] = next_link
    return 200, json.dumps(body)


def _route(url: str) -> str:
    """Pick the route for one request URL: ``pages`` / ``blogposts`` / ``spaces``."""
    parsed = urlparse(url)
    if parsed.path.endswith("/wiki/rest/api/search"):
        cql = parse_qs(parsed.query).get("cql", [""])[0]
        return "blogposts" if "type = blogpost" in cql else "pages"
    if parsed.path.endswith("/wiki/api/v2/spaces"):
        return "spaces"
    raise AssertionError(f"unexpected transport URL: {url}")


class _FakeTransport:
    """Records every call; replays canned pages per URL route.

    A route listed in ``routes`` pops its ``(status, body)`` pages in order
    and fails on an extra call; an unlisted route always serves an empty 200
    page, so config-only tests need no fixtures.
    """

    def __init__(
        self,
        routes: dict[str, list[tuple[int, str]]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._routes = {name: list(pages) for name, pages in (routes or {}).items()}
        self._error = error

    def __call__(self, url: str, headers: dict[str, str]) -> tuple[int, str]:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        name = _route(url)
        pages = self._routes.get(name)
        if pages:
            return pages.pop(0)
        if name in self._routes:
            raise AssertionError(f"unexpected transport call for route {name!r}: {url}")
        if name == "spaces":
            return _spaces_page([])
        return _search_page([])


def _connector(transport: _FakeTransport | None = None) -> ConfluenceConnector:
    return ConfluenceConnector(
        BASE_URL,
        EMAIL,
        API_TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _populated_routes() -> dict[str, list[tuple[int, str]]]:
    """Fresh one-page routes for every stream: the populated-window fixture."""
    return {
        "pages": [
            _search_page(
                [
                    _result("10001", "2026-01-01T10:30:00.000+00:00"),
                    _result("10002", "2026-01-01T11:30:00.000+00:00"),
                ]
            )
        ],
        "blogposts": [
            _search_page(
                [_result("20001", "2026-01-01T10:45:00.000+00:00", content_type="blogpost")]
            )
        ],
        "spaces": [
            _spaces_page(
                [
                    _space("30001", "2026-01-01T10:15:00.000Z"),
                    _space("30002", "2026-01-01T11:15:00.000Z"),
                ]
            )
        ],
    }


@pytest.fixture(autouse=True)
def _no_confluence_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_CONFLUENCE_BASE_URL", "BALT_CONFLUENCE_EMAIL", "BALT_CONFLUENCE_API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (5.5) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONFLUENCE_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_CONFLUENCE_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_CONFLUENCE_API_TOKEN", "env-token")
    settings = ConfluenceSettings()  # no connector arguments involved
    assert settings.base_url == "https://env.atlassian.net"
    assert settings.email == "env@example.com"
    assert settings.api_token == "env-token"
    for name, variable in (
        ("base_url", "BALT_CONFLUENCE_BASE_URL"),
        ("email", "BALT_CONFLUENCE_EMAIL"),
        ("api_token", "BALT_CONFLUENCE_API_TOKEN"),
    ):
        description = ConfluenceSettings.model_fields[name].description or ""
        assert variable in description


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONFLUENCE_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_CONFLUENCE_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_CONFLUENCE_API_TOKEN", "env-token")
    transport = _FakeTransport()
    list(ConfluenceConnector(transport=transport).extract("pages", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.atlassian.net"
    assert headers["Authorization"] == _basic("env@example.com", "env-token")


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_CONFLUENCE_BASE_URL", "https://env.atlassian.net")
    monkeypatch.setenv("BALT_CONFLUENCE_EMAIL", "env@example.com")
    monkeypatch.setenv("BALT_CONFLUENCE_API_TOKEN", "env-token")
    transport = _FakeTransport()
    connector = ConfluenceConnector(BASE_URL, EMAIL, API_TOKEN, transport=transport)
    list(connector.extract("pages", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "example.atlassian.net"
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"email": EMAIL, "api_token": API_TOKEN}, "BALT_CONFLUENCE_BASE_URL"),
        ({"base_url": BASE_URL, "api_token": API_TOKEN}, "BALT_CONFLUENCE_EMAIL"),
        ({"base_url": BASE_URL, "email": EMAIL}, "BALT_CONFLUENCE_API_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = ConfluenceConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("pages", WINDOW)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'pages'" in str(excinfo.value)
    assert "'blogposts'" in str(excinfo.value)
    assert "'spaces'" in str(excinfo.value)


def test_streams_declares_all_specs() -> None:
    assert _connector().streams() == (PAGES_SPEC, BLOGPOSTS_SPEC, SPACES_SPEC)


# --- request construction (2.1) ----------------------------------------------


def test_transport_receives_url_authorization_and_cql() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("pages", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "example.atlassian.net"
    assert parsed.path == "/wiki/rest/api/search"
    query = parse_qs(parsed.query)
    assert query["limit"] == ["100"]  # documented default 25, no documented maximum
    assert query["cql"] == [EXPECTED_CQL_PAGES]
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)
    assert headers["Accept"] == "application/json"


def test_spaces_request_uses_documented_maximum_limit() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("spaces", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/wiki/api/v2/spaces"
    assert parse_qs(parsed.query)["limit"] == ["250"]  # documented maximum
    assert headers["Authorization"] == _basic(EMAIL, API_TOKEN)


# --- window semantics: content streams (2.2) ---------------------------------


def test_half_open_filtering_at_both_boundaries() -> None:
    results = [
        _result("10001", "2026-01-01T09:59:00.000+00:00"),
        _result("10002", "2026-01-01T10:00:00.000+00:00"),
        _result("10003", "2026-01-01T11:59:00.000+00:00"),
        _result("10004", "2026-01-01T12:00:00.000+00:00"),
    ]
    transport = _FakeTransport({"pages": [_search_page(results)]})
    rows = _rows_of(_connector(transport).extract("pages", WINDOW))
    assert [row["content_id"] for row in rows] == ["10002", "10003"]


def test_sub_second_bounds_are_exact_despite_minute_precision_cql() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, 0, 0, 500000, tzinfo=UTC),
    )
    results = [
        _result("10001", "2026-01-01T10:00:00.250+00:00"),  # below start; CQL floors
        _result("10002", "2026-01-01T10:00:00.750+00:00"),
        _result("10003", "2026-01-01T12:00:00.499+00:00"),
        _result("10004", "2026-01-01T12:00:00.500+00:00"),  # end is exclusive
    ]
    transport = _FakeTransport({"pages": [_search_page(results)]})
    rows = _rows_of(_connector(transport).extract("pages", window))
    assert [row["content_id"] for row in rows] == ["10002", "10003"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    assert query["cql"] == [
        'type = page AND lastmodified >= "2025-12-31 10:00" '
        'AND lastmodified < "2026-01-02 12:01" ORDER BY lastmodified asc'
    ]


def test_historical_window_is_independent_of_now() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    results = [
        _result("9001", "2023-06-15T08:00:00.000+00:00"),
        _result("9002", "2023-06-16T08:00:00.000+00:00"),  # outside the window
    ]
    transport = _FakeTransport({"pages": [_search_page(results)]})
    rows = _rows_of(_connector(transport).extract("pages", window))
    assert [row["content_id"] for row in rows] == ["9001"]
    query = parse_qs(urlparse(transport.calls[0][0]).query)
    # CQL bounds are exactly the window ±24 h — derived only from the window.
    assert query["cql"] == [
        'type = page AND lastmodified >= "2023-06-14 00:00" '
        'AND lastmodified < "2023-06-17 00:00" ORDER BY lastmodified asc'
    ]


# --- projection and schema drift (5.4) ---------------------------------------


def test_5_schema_drift_missing_declared_field_raises_with_zero_batches() -> None:
    result = _result("10001", "2026-01-01T10:30:00.000+00:00")
    del result["space"]  # space_key and space_name become absent, not null
    transport = _FakeTransport({"pages": [_search_page([result])]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="space_key") as excinfo:
        emitted.extend(_connector(transport).extract("pages", WINDOW))
    assert "'pages'" in str(excinfo.value)
    assert emitted == []


def test_5_schema_drift_undeclared_field_added_leaves_stream_unchanged() -> None:
    result = _result("10001", "2026-01-01T10:30:00.000+00:00")
    result["labels"] = ["beta"]
    result["content"]["history"] = {"createdDate": "2025-12-30T09:00:00.000+00:00"}
    result["_links"] = {"webui": "/wiki/spaces/DEV/pages/10001"}
    transport = _FakeTransport({"pages": [_search_page([result])]})
    batches = list(_connector(transport).extract("pages", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(PAGES_SPEC.schema, check_metadata=False)
    for name in ("labels", "history", "_links", "excerpt", "score"):
        assert name not in batches[0].schema.names


def test_record_level_sparsity_is_not_schema_drift() -> None:
    attached = _result("10001", "2026-01-01T10:30:00.000+00:00")
    unattached = _result("10002", "2026-01-01T10:45:00.000+00:00", space=None)
    transport = _FakeTransport({"pages": [_search_page([attached, unattached])]})
    rows = _rows_of(_connector(transport).extract("pages", WINDOW))
    assert [row["space_key"] for row in rows] == ["DEV", None]
    assert rows[1]["space_name"] is None


# --- pagination and ordering (2.3) -------------------------------------------


def test_multi_page_pagination_emits_all_rows_once_in_declared_order() -> None:
    page1 = [_result("10001", "2026-01-01T10:05:00.000+00:00")]
    page2 = [
        # tied on lastModified, served out of order: client-side id tie-break
        _result("10003", "2026-01-01T10:15:00.000+00:00"),
        _result("10002", "2026-01-01T10:15:00.000+00:00"),
    ]
    page3 = [_result("10004", "2026-01-01T11:45:00.000+00:00")]
    transport = _FakeTransport(
        {
            "pages": [
                _search_page(page1, next_link="/rest/api/search?cursor=cursor-1"),
                _search_page(
                    page2,
                    next_link=f"{BASE_URL}/wiki/rest/api/search?cursor=cursor-2",
                ),
                _search_page(page3),
            ]
        }
    )
    batches = list(_connector(transport).extract("pages", WINDOW))
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert [row["content_id"] for row in rows] == ["10001", "10002", "10003", "10004"]
    for batch in batches:
        assert batch.schema.equals(PAGES_SPEC.schema, check_metadata=False)
    assert len(transport.calls) == 3
    first_url, _ = transport.calls[0]
    first_query = parse_qs(urlparse(first_url).query)
    assert "cursor" not in first_query
    assert first_query["cql"] == [EXPECTED_CQL_PAGES]
    # relative cursor links resolve against {base_url}/wiki; absolute as-is
    assert transport.calls[1][0] == f"{BASE_URL}/wiki/rest/api/search?cursor=cursor-1"
    assert transport.calls[2][0] == f"{BASE_URL}/wiki/rest/api/search?cursor=cursor-2"


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.confluence.connector._BATCH_ROWS", 2)
    results = [
        _result(f"1000{offset}", f"2026-01-01T10:0{offset}:00.000+00:00") for offset in range(5)
    ]
    transport = _FakeTransport({"pages": [_search_page(results)]})
    batches = list(_connector(transport).extract("pages", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(PAGES_SPEC.schema, check_metadata=False)


# --- window semantics: spaces stream (3.1) -----------------------------------


def test_spaces_half_open_filtering_at_both_boundaries() -> None:
    spaces = [
        _space("30001", "2026-01-01T09:59:00.000Z"),
        _space("30002", "2026-01-01T10:00:00.000Z"),
        _space("30003", "2026-01-01T11:59:00.000Z"),
        _space("30004", "2026-01-01T12:00:00.000Z"),
    ]
    transport = _FakeTransport({"spaces": [_spaces_page(spaces)]})
    rows = _rows_of(_connector(transport).extract("spaces", WINDOW))
    assert [row["space_id"] for row in rows] == ["30002", "30003"]


def test_spaces_multi_page_listing_emits_all_in_window_once_in_declared_order() -> None:
    page1 = [
        _space("30001", "2026-01-01T10:05:00.000Z"),
        # tied on createdAt, served out of order: client-side id tie-break
        _space("30003", "2026-01-01T10:15:00.000Z"),
        _space("30002", "2026-01-01T10:15:00.000Z"),
    ]
    page2 = [
        _space("30004", "2026-01-01T09:00:00.000Z"),  # outside the window
        _space("30005", "2026-01-01T11:45:00.000Z"),
    ]
    transport = _FakeTransport(
        {
            "spaces": [
                _spaces_page(page1, next_link="/wiki/api/v2/spaces?cursor=cursor-1"),
                _spaces_page(page2),
            ]
        }
    )
    rows = _rows_of(_connector(transport).extract("spaces", WINDOW))
    assert [row["space_id"] for row in rows] == ["30001", "30002", "30003", "30005"]
    assert len(transport.calls) == 2
    assert transport.calls[1][0] == f"{BASE_URL}/wiki/api/v2/spaces?cursor=cursor-1"


def test_spaces_zero_in_window_yields_valid_zero_row_stream() -> None:
    page = _spaces_page([_space("30001", "2026-01-01T09:00:00.000Z")])
    transport = _FakeTransport({"spaces": [page, page]})
    connector = _connector(transport)
    assert list(connector.extract("spaces", WINDOW)) == []
    table = to_table(SPACES_SPEC, connector.extract("spaces", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(SPACES_SPEC.schema, check_metadata=False)


# --- failure translation (4.1 / case 4) --------------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_4_auth_failure_raises_with_status_and_credentials_vars(status: int) -> None:
    transport = _FakeTransport({"pages": [(status, '{"message":"Unauthorized"}')]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(PermissionError) as excinfo:
        emitted.extend(_connector(transport).extract("pages", WINDOW))
    message = str(excinfo.value)
    assert str(status) in message
    assert "/wiki/rest/api/search" in message
    assert "BALT_CONFLUENCE_EMAIL" in message
    assert "BALT_CONFLUENCE_API_TOKEN" in message
    assert emitted == []  # a failed page emits nothing


def test_4_non_2xx_raises_with_status_endpoint_and_body_snippet() -> None:
    transport = _FakeTransport({"pages": [(503, "upstream connect error")]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError) as excinfo:
        emitted.extend(_connector(transport).extract("pages", WINDOW))
    message = str(excinfo.value)
    assert "503" in message
    assert "/wiki/rest/api/search" in message
    assert "upstream connect error" in message
    assert emitted == []


def test_4_transport_failure_raises_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    with pytest.raises(ConnectionError, match="timed out") as excinfo:
        list(_connector(transport).extract("pages", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "JSON"),
        ('["not", "an", "object"]', "JSON"),
        ('{"size": 0, "_links": {}}', "results"),  # 200 without a results list
    ],
)
def test_4_malformed_payload_raises_value_error_without_batches(body: str, needle: str) -> None:
    transport = _FakeTransport({"pages": [(200, body)]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):
        emitted.extend(_connector(transport).extract("pages", WINDOW))
    assert emitted == []


# --- contract acceptance (5.1-5.3 / cases 1-3) --------------------------------


def test_1_populated_window_matches_spec() -> None:
    connector = _connector(_FakeTransport(_populated_routes()))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"pages": 2, "blogposts": 1, "spaces": 2}
    rows = _rows_of(_connector(_FakeTransport(_populated_routes())).extract("pages", WINDOW))
    assert rows[0]["last_modified"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)
    assert rows[0]["page_url"] == "/wiki/spaces/DEV/pages/10001"


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()
    for spec in connector.streams():
        assert list(connector.extract(spec.name, WINDOW)) == []
        table = to_table(spec, connector.extract(spec.name, WINDOW))
        assert table.num_rows == 0
        assert table.schema.equals(spec.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"pages": 0, "blogposts": 0, "spaces": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    once = _populated_routes()
    routes = {name: pages + pages for name, pages in once.items()}
    connector = _connector(_FakeTransport(routes))
    first = {name: _rows_of(connector.extract(name, WINDOW)) for name in routes}
    second = {name: _rows_of(connector.extract(name, WINDOW)) for name in routes}
    assert first == second
    assert [row["content_id"] for row in first["pages"]] == ["10001", "10002"]
    assert [row["space_id"] for row in first["spaces"]] == ["30001", "30002"]
