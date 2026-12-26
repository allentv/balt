"""Unit tests for the Webflow connector: checklist cases + drift scenarios.

All HTTP is faked through the ``transport=`` seam: sanitized inline JSON
envelopes routed by URL, no network, no real credentials. The five mandated
cases (populated, empty, idempotent rerun, error handling, schema drift) run
through ``assert_connector_contract`` alongside the window, pagination,
projection, and request-construction checks from design.md.
"""

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import urlsplit

import pyarrow as pa
import pytest

from balt.connectors.webflow import (
    COLLECTIONS_SPEC,
    ITEMS_SPEC,
    SITES_SPEC,
    WebflowConnector,
    WebflowSettings,
)
from balt.connectors.webflow import connector as webflow_connector_module
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

TOKEN = "test-access-token"
SITE_ID = "42feed01"
BASE = "https://api.webflow.com"
SITES_URL = f"{BASE}/v2/sites"
PAGE_LIMIT = 100

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
)


def _collections_url(site_id: str = SITE_ID) -> str:
    return f"{BASE}/v2/sites/{site_id}/collections"


def _items_url(collection_id: str, offset: int) -> str:
    return f"{BASE}/v2/collections/{collection_id}/items?offset={offset}&limit={PAGE_LIMIT}"


def _site_row(site_id: str = "1001", **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": site_id,
        "workspaceId": "ws-001",
        "displayName": "Example Site",
        "shortName": "example",
        # Undeclared by SITES_SCHEMA: must never surface in the stream.
        "previewUrl": "https://example.webflow.io",
        "timeZone": "America/New_York",
        "createdOn": "2025-06-01T12:00:00Z",
        "lastUpdated": "2026-01-01T00:30:00Z",
        "lastPublished": "2026-01-01T00:45:00Z",
    }
    record.update(overrides)
    return record


def _collection_row(collection_id: str = "2001", **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": collection_id,
        "displayName": "Blog Posts",
        "singularName": "Blog Post",
        "slug": "blog-posts",
        "createdOn": "2025-07-01T00:00:00Z",
        "lastUpdated": "2026-01-01T00:35:00Z",
        "fields": [
            {"id": "f-name", "isRequired": False, "type": "PlainText", "slug": "name"},
            {"id": "f-body", "type": "RichText", "slug": "body"},
        ],
    }
    record.update(overrides)
    return record


def _item_row(item_id: str = "3001", **overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": item_id,
        "cmsLocaleId": "65f19a5b0d",
        "lastPublished": "2026-01-01T00:50:00Z",
        "lastUpdated": "2026-01-01T00:30:00Z",
        "createdOn": "2025-08-01T00:00:00Z",
        "isArchived": False,
        "isDraft": False,
        "fieldData": {
            "name": f"Post {item_id}",
            "slug": f"post-{item_id}",
            "body": "<p>Hi</p>",
        },
    }
    record.update(overrides)
    return record


def _json(payload: Any) -> tuple[int, bytes]:
    return 200, json.dumps(payload).encode()


def _items_payload(
    items: list[dict[str, Any]], total: int, offset: int
) -> tuple[int, bytes]:
    return _json(
        {
            "items": items,
            "pagination": {"limit": PAGE_LIMIT, "offset": offset, "total": total},
        }
    )


def _populated_routes() -> dict[str, tuple[int, bytes] | Exception]:
    """One in-window row per stream: what the canonical contract extract reads."""
    return {
        SITES_URL: _json({"sites": [_site_row()]}),
        _collections_url(): _json({"collections": [_collection_row()]}),
        _items_url("2001", 0): _items_payload([_item_row()], total=1, offset=0),
    }


class _FakeTransport:
    """URL-routed fake: records every request; replays canned ``(status, body)``.

    Routes match the full URL first (the query matters for offset paging), then
    the bare path; an Exception value is raised instead of returned.
    """

    def __init__(
        self, routes: dict[str, tuple[int, bytes] | Exception] | None = None
    ) -> None:
        self.routes: dict[str, tuple[int, bytes] | Exception] = dict(routes or {})
        self.requests: list[dict[str, Any]] = []

    def __call__(self, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        self.requests.append({"url": url, "headers": dict(headers)})
        if url in self.routes:
            route = self.routes[url]
        elif urlsplit(url).path in self.routes:
            route = self.routes[urlsplit(url).path]
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        if isinstance(route, Exception):
            raise route
        return route


def _connector(transport: _FakeTransport | None = None) -> WebflowConnector:
    return WebflowConnector(
        access_token=TOKEN,
        site_id=SITE_ID,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _emitted(batches: list[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_webflow_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("BALT_WEBFLOW_ACCESS_TOKEN", "BALT_WEBFLOW_SITE_ID"):
        monkeypatch.delenv(variable, raising=False)


# --- configuration and streams (1.2) ----------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WEBFLOW_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_WEBFLOW_SITE_ID", "env-site")
    settings = WebflowSettings()  # no connector arguments involved
    assert settings.access_token == "env-token"
    assert settings.site_id == "env-site"


def test_settings_descriptions_name_environment_variables() -> None:
    for field_name, variable in (
        ("access_token", "BALT_WEBFLOW_ACCESS_TOKEN"),
        ("site_id", "BALT_WEBFLOW_SITE_ID"),
    ):
        description = WebflowSettings.model_fields[field_name].description or ""
        assert variable in description


def test_env_credentials_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WEBFLOW_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_WEBFLOW_SITE_ID", "env-site")
    transport = _FakeTransport({_collections_url("env-site"): _json({"collections": []})})
    list(WebflowConnector(transport=transport).extract("collections", WINDOW))
    request = transport.requests[0]
    assert request["url"] == f"{BASE}/v2/sites/env-site/collections"
    assert request["headers"]["Authorization"] == "Bearer env-token"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_WEBFLOW_ACCESS_TOKEN", "env-token")
    monkeypatch.setenv("BALT_WEBFLOW_SITE_ID", "env-site")
    transport = _FakeTransport({_collections_url(): _json({"collections": []})})
    list(_connector(transport).extract("collections", WINDOW))
    request = transport.requests[0]
    assert request["url"] == f"{BASE}/v2/sites/{SITE_ID}/collections"
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_WEBFLOW_ACCESS_TOKEN"),
        ({"access_token": TOKEN}, "BALT_WEBFLOW_SITE_ID"),
        ({"site_id": SITE_ID}, "BALT_WEBFLOW_ACCESS_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(config: dict[str, str], missing: str) -> None:
    connector = WebflowConnector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("sites", WINDOW)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("payments", WINDOW)
    message = str(excinfo.value)
    for declared in ("'sites'", "'collections'", "'items'"):
        assert declared in message


def test_streams_declares_three_fixed_specs() -> None:
    assert _connector().streams() == (SITES_SPEC, COLLECTIONS_SPEC, ITEMS_SPEC)


# --- transport seam + request construction (2.1) ----------------------------


def test_requests_use_v2_paths_bearer_and_json_accept_only() -> None:
    transport = _FakeTransport(_populated_routes())
    connector = _connector(transport)
    for stream in ("sites", "collections", "items"):
        list(connector.extract(stream, WINDOW))
    assert len(transport.requests) == 4  # sites + collections + collections + one item page
    for request in transport.requests:
        url = request["url"]
        assert url.startswith(f"{BASE}/v2/")
        assert "/beta/" not in url
        headers = {key.lower(): value for key, value in request["headers"].items()}
        assert headers["authorization"] == f"Bearer {TOKEN}"
        assert headers["accept"] == "application/json"
        for retired in ("accept-version", "api_version", "x-webflow-version"):
            assert retired not in headers


# --- window semantics + projection (2.2) ------------------------------------


def test_boundary_rows_kept_per_half_open_window() -> None:
    rows = [
        _site_row("0001", lastUpdated="2025-12-31T23:00:00Z"),  # before start: dropped
        _site_row("0002", lastUpdated="2026-01-01T00:00:00Z"),  # start is inclusive
        _site_row("0003", lastUpdated="2026-01-02T23:59:00Z"),
        _site_row("0004", lastUpdated="2026-01-03T00:00:00Z"),  # end is exclusive
    ]
    transport = _FakeTransport({SITES_URL: _json({"sites": rows})})
    emitted = _emitted(list(_connector(transport).extract("sites", WINDOW)))
    assert [row["id"] for row in emitted] == ["0002", "0003"]


def test_sub_day_window_selects_by_row_timestamp() -> None:
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 10, tzinfo=UTC),
        end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    )
    rows = [
        _site_row("0001", lastUpdated="2026-01-01T09:30:00Z"),  # dropped
        _site_row("0002", lastUpdated="2026-01-01T10:00:00Z"),
        _site_row("0003", lastUpdated="2026-01-01T11:59:00Z"),
        _site_row("0004", lastUpdated="2026-01-01T12:00:00Z"),  # dropped
    ]
    transport = _FakeTransport({SITES_URL: _json({"sites": rows})})
    emitted = _emitted(list(_connector(transport).extract("sites", window)))
    assert [row["id"] for row in emitted] == ["0002", "0003"]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2025, 12, 1, tzinfo=UTC),
        end=datetime(2025, 12, 2, tzinfo=UTC),
    )
    rows = [
        _site_row("0001", lastUpdated="2025-12-01T12:00:00Z"),
        _site_row("0002", lastUpdated="2026-01-01T00:30:00Z"),
    ]
    transport = _FakeTransport({SITES_URL: _json({"sites": rows})})
    emitted = _emitted(list(_connector(transport).extract("sites", window)))
    assert [row["id"] for row in emitted] == ["0001"]


def test_collections_stream_reads_configured_site_endpoint() -> None:
    transport = _FakeTransport({_collections_url(): _json({"collections": []})})
    list(_connector(transport).extract("collections", WINDOW))
    assert len(transport.requests) == 1
    assert transport.requests[0]["url"] == _collections_url()


def test_collection_fields_absent_defaults_to_empty_json_list() -> None:
    record = _collection_row()
    del record["fields"]
    transport = _FakeTransport({_collections_url(): _json({"collections": [record]})})
    emitted = _emitted(list(_connector(transport).extract("collections", WINDOW)))
    assert emitted[0]["fields"] == "[]"
    # Present fields render as one compact, rerun-stable JSON string.
    full = _FakeTransport({_collections_url(): _json({"collections": [_collection_row()]})})
    present = _emitted(list(_connector(full).extract("collections", WINDOW)))[0]
    assert json.loads(present["fields"]) == _collection_row()["fields"]
    assert ", " not in present["fields"]


# --- items: pagination, tagging, one schema (2.3) ---------------------------


def test_items_page_with_offset_limit_until_total() -> None:
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json({"collections": [_collection_row("2001")]}),
        _items_url("2001", 0): _items_payload(
            [_item_row("3001"), _item_row("3002")], total=3, offset=0
        ),
        _items_url("2001", 2): _items_payload([_item_row("3003")], total=3, offset=2),
    }
    transport = _FakeTransport(routes)
    emitted = _emitted(list(_connector(transport).extract("items", WINDOW)))
    assert [row["id"] for row in emitted] == ["3001", "3002", "3003"]
    item_urls = [request["url"] for request in transport.requests if "/items" in request["url"]]
    assert item_urls == [_items_url("2001", 0), _items_url("2001", 2)]


def test_items_span_every_collection_and_carry_collection_id() -> None:
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json(
            {"collections": [_collection_row("c1"), _collection_row("c2"), _collection_row("c3")]}
        ),
        _items_url("c1", 0): _items_payload([_item_row("5001")], total=1, offset=0),
        _items_url("c2", 0): _items_payload([_item_row("5002")], total=1, offset=0),
        _items_url("c3", 0): _items_payload([_item_row("5003")], total=1, offset=0),
    }
    transport = _FakeTransport(routes)
    emitted = _emitted(list(_connector(transport).extract("items", WINDOW)))
    assert [row["collection_id"] for row in emitted] == ["c1", "c2", "c3"]
    assert [request["url"] for request in transport.requests] == [
        _collections_url(),
        _items_url("c1", 0),
        _items_url("c2", 0),
        _items_url("c3", 0),
    ]


def test_items_sort_by_collection_then_id() -> None:
    routes: dict[str, tuple[int, bytes] | Exception] = {
        # The collections envelope itself is deliberately out of order.
        _collections_url(): _json(
            {"collections": [_collection_row("c2"), _collection_row("c1")]}
        ),
        _items_url("c1", 0): _items_payload(
            [_item_row("3010"), _item_row("3002")], total=2, offset=0
        ),
        _items_url("c2", 0): _items_payload([_item_row("2005")], total=1, offset=0),
    }
    emitted = _emitted(list(_connector(_FakeTransport(routes)).extract("items", WINDOW)))
    assert [(row["collection_id"], row["id"]) for row in emitted] == [
        ("c1", "3002"),
        ("c1", "3010"),
        ("c2", "2005"),
    ]


def test_differently_shaped_collections_share_one_declared_schema() -> None:
    blog = _item_row("3001", fieldData={"name": "Post", "slug": "post", "body": "<p>Hi</p>"})
    product = _item_row(
        "3002", fieldData={"name": "Widget", "slug": "widget", "price": "9.99", "in-stock": True}
    )
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json(
            {"collections": [_collection_row("2001"), _collection_row("2002", slug="products")]}
        ),
        _items_url("2001", 0): _items_payload([blog], total=1, offset=0),
        _items_url("2002", 0): _items_payload([product], total=1, offset=0),
    }
    batches = list(_connector(_FakeTransport(routes)).extract("items", WINDOW))
    for batch in batches:
        assert batch.schema.equals(ITEMS_SPEC.schema, check_metadata=False)
    rows = _emitted(batches)
    assert [row["collection_id"] for row in rows] == ["2001", "2002"]
    assert json.loads(rows[0]["field_data"]) == {
        "body": "<p>Hi</p>",
        "name": "Post",
        "slug": "post",
    }
    assert json.loads(rows[1]["field_data"])["price"] == "9.99"


def test_field_data_compact_json_is_byte_identical_across_reruns() -> None:
    expected = '{"body":"<p>Hi</p>","name":"Post 3001","slug":"post-3001"}'
    values = []
    for _ in range(2):
        transport = _FakeTransport(_populated_routes())
        rows = _emitted(list(_connector(transport).extract("items", WINDOW)))
        values.append(rows[0]["field_data"])
    assert values == [expected, expected]


def test_failed_items_page_emits_zero_batches() -> None:
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json({"collections": [_collection_row("2001")]}),
        _items_url("2001", 0): _items_payload([_item_row("3001")], total=2, offset=0),
        _items_url("2001", 1): (500, b"Internal Server Error"),
    }
    transport = _FakeTransport(routes)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(RuntimeError, match="HTTP 500"):
        emitted.extend(_connector(transport).extract("items", WINDOW))
    assert emitted == []


@pytest.mark.parametrize(
    "corrupt",
    [False, True],
    ids=["fieldData-missing", "fieldData-non-object"],
)
def test_missing_or_non_object_field_data_raises_zero_batches(corrupt: bool) -> None:
    record = _item_row()
    if corrupt:
        record["fieldData"] = "not-an-object"
    else:
        del record["fieldData"]
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json({"collections": [_collection_row("2001")]}),
        _items_url("2001", 0): _items_payload([record], total=1, offset=0),
    }
    transport = _FakeTransport(routes)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="fieldData"):
        emitted.extend(_connector(transport).extract("items", WINDOW))
    assert emitted == []


def test_items_response_missing_pagination_raises_zero_batches() -> None:
    routes: dict[str, tuple[int, bytes] | Exception] = {
        _collections_url(): _json({"collections": [_collection_row("2001")]}),
        _items_url("2001", 0): _json({"items": [_item_row()]}),
    }
    transport = _FakeTransport(routes)
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="pagination"):
        emitted.extend(_connector(transport).extract("items", WINDOW))
    assert emitted == []


def test_rows_flush_in_batch_rows_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webflow_connector_module, "_BATCH_ROWS", 2)
    rows = [_site_row("1001"), _site_row("1002"), _site_row("1003")]
    transport = _FakeTransport({SITES_URL: _json({"sites": rows})})
    batches = list(_connector(transport).extract("sites", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 1]
    for batch in batches:
        assert batch.schema.equals(SITES_SPEC.schema, check_metadata=False)


# --- failure translation (3.1) ----------------------------------------------


def test_http_401_raises_with_status_endpoint_and_message() -> None:
    body = b'{"errors":[{"message":"token was rejected"}]}'
    transport = _FakeTransport({SITES_URL: (401, body)})
    with pytest.raises(PermissionError) as excinfo:
        list(_connector(transport).extract("sites", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 401" in message
    assert SITES_URL in message
    assert "token was rejected" in message


def test_http_429_rate_limit_raises_with_status_endpoint_and_snippet() -> None:
    transport = _FakeTransport({SITES_URL: (429, b"rate limit exceeded")})
    with pytest.raises(RuntimeError) as excinfo:
        list(_connector(transport).extract("sites", WINDOW))
    message = str(excinfo.value)
    assert "HTTP 429" in message
    assert SITES_URL in message
    assert "rate limit exceeded" in message


def test_malformed_json_raises_value_error() -> None:
    transport = _FakeTransport({SITES_URL: (200, b"<html>gateway error</html>")})
    with pytest.raises(ValueError, match="not valid JSON"):
        list(_connector(transport).extract("sites", WINDOW))


@pytest.mark.parametrize(
    ("payload", "needle"),
    [
        ([1, 2], "JSON object"),
        ({"unexpected": []}, "'sites' list"),
    ],
)
def test_wrong_json_structure_raises_value_error(payload: Any, needle: str) -> None:
    transport = _FakeTransport({SITES_URL: _json(payload)})
    with pytest.raises(ValueError, match=needle):
        list(_connector(transport).extract("sites", WINDOW))


def test_connection_failure_raises_connection_error() -> None:
    transport = _FakeTransport({SITES_URL: URLError("dns failure")})
    with pytest.raises(ConnectionError, match="could not be reached"):
        list(_connector(transport).extract("sites", WINDOW))


# --- contract acceptance (4.1-4.4) ------------------------------------------


def test_1_populated_window_matches_contract() -> None:
    """Case 1 — populated window matching spec.schema for all three streams."""
    transport = _FakeTransport(_populated_routes())
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"sites": 1, "collections": 1, "items": 1}
    rows = _emitted(list(_connector(transport).extract("sites", WINDOW)))
    assert rows[0]["event_date"] == date(2026, 1, 1)
    assert rows[0]["last_updated"] == datetime(2026, 1, 1, 0, 30, tzinfo=UTC)


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    routes: dict[str, tuple[int, bytes] | Exception] = {
        SITES_URL: _json({"sites": [_site_row(lastUpdated="2025-12-31T23:00:00Z")]}),
        _collections_url(): _json({"collections": []}),
    }
    connector = _connector(_FakeTransport(routes))
    assert list(connector.extract("sites", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"sites": 0, "collections": 0, "items": 0}


@pytest.mark.parametrize("stream", ["sites", "collections", "items"])
def test_3_idempotent_rerun_emits_identical_batches(stream: str) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""

    def run() -> list[dict[str, Any]]:
        transport = _FakeTransport(_populated_routes())
        batches = list(_connector(transport).extract(stream, WINDOW))
        return _emitted(batches)

    first, second = run(), run()
    assert first  # a vacuous pass would prove nothing
    assert first == second


@pytest.mark.parametrize(
    ("route", "error", "needle"),
    [
        ((200, b"<html>not json</html>"), ValueError, "not valid JSON"),
        ((401, b'{"errors":[{"message":"Unauthorized token"}]}'), PermissionError, "HTTP 401"),
        ((429, b"rate limit exceeded"), RuntimeError, "HTTP 429"),
        ((200, b'"just a string"'), ValueError, "JSON object"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    route: tuple[int, bytes], error: type[Exception], needle: str
) -> None:
    """Case 4 — a failed payload emits zero batches."""
    transport = _FakeTransport({SITES_URL: route})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(error, match=needle):
        emitted.extend(_connector(transport).extract("sites", WINDOW))
    assert emitted == []


def test_5_undeclared_field_added_to_source_leaves_stream_unchanged() -> None:
    """Case 5a — a source column added after the spec drops out at projection."""
    record = _site_row(seo={"title": "Extra"}, newColumn="added after declaration")
    transport = _FakeTransport({SITES_URL: _json({"sites": [record]})})
    batches = list(_connector(transport).extract("sites", WINDOW))
    assert batches[0].schema.equals(SITES_SPEC.schema, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert set(row) == set(SITES_SPEC.schema.names)
    assert "previewUrl" not in row and "newColumn" not in row


def test_5_declared_field_missing_raises_with_zero_batches() -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    record = _site_row()
    del record["lastUpdated"]
    transport = _FakeTransport({SITES_URL: _json({"sites": [record]})})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="last_updated"):
        emitted.extend(_connector(transport).extract("sites", WINDOW))
    assert emitted == []
