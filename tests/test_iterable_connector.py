"""Unit tests for the Iterable connector: checklist cases + drift scenarios.

Iterable is reached only through the injectable transport seam, so every
response is a sanitized inline fixture and no network is involved. The
five-case checklist (populated / empty / idempotent / error / schema drift)
from AGENTS.md is joined by the window, pagination, ordering, and catalog
binding cases from this change's tasks.
"""

import json
import urllib.error
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest

from balt.connectors.iterable import (
    CAMPAIGNS_SPEC,
    CATALOG_ITEMS_SCHEMA,
    IterableAPIError,
    IterableConnector,
    IterableSettings,
    TransportResponse,
    catalog_items_spec,
)
from balt.contracts import ExtractWindow, to_table
from balt.testing import assert_connector_contract

BASE_URL = "https://example.iterable.com"
API_KEY = "sanitized-iterable-api-key"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _ms(moment: datetime) -> int:
    """Epoch milliseconds for a tz-aware datetime (fixture timestamps)."""
    return (moment - _EPOCH) // timedelta(milliseconds=1)


def _at(hour: int, minute: int = 0) -> int:
    """Epoch milliseconds for 2026-01-01 at the given UTC hour/minute."""
    return _ms(datetime(2026, 1, 1, hour, minute, tzinfo=UTC))


def _campaign(campaign_id: int, created_at: int, **fields: Any) -> dict[str, Any]:
    """One sanitized Iterable campaign payload (epoch-ms timestamps)."""
    declared: dict[str, Any] = {
        "id": campaign_id,
        "name": f"Campaign {campaign_id}",
        "type": "Blast",
        "campaignState": "Finished",
        "messageMedium": "email",
        "templateId": 778234,
        "createdAt": created_at,
        "updatedAt": created_at + 60_000,
        "startAt": created_at,
        "endedAt": created_at + 3_600_000,
        "sendSize": 12_500,
        "labels": ["winter", "launch"],
    }
    declared.update(fields)
    return declared


def _item(item_id: str, last_modified: int, **fields: Any) -> dict[str, Any]:
    """One sanitized Iterable catalog item payload."""
    declared: dict[str, Any] = {
        "catalogName": "products",
        "itemId": item_id,
        "lastModified": last_modified,
        "value": {"sku": item_id, "price": 19.99},
    }
    declared.update(fields)
    return declared


def _campaigns_page(
    campaigns: list[dict[str, Any]], *, next_page_url: str | None = None
) -> TransportResponse:
    payload: dict[str, Any] = {
        "campaigns": campaigns,
        "totalCampaignsCount": len(campaigns),
    }
    if next_page_url is not None:
        payload["nextPageUrl"] = next_page_url
    return TransportResponse(status=200, body=json.dumps(payload))


def _items_page(items: list[dict[str, Any]]) -> TransportResponse:
    payload: dict[str, Any] = {
        "catalogItemsWithProperties": items,
        "totalItemsCount": len(items),
    }
    return TransportResponse(status=200, body=json.dumps(payload))


def _error(status: int, code: str, msg: str) -> TransportResponse:
    payload: dict[str, str] = {"code": code, "msg": msg}
    return TransportResponse(status=status, body=json.dumps(payload))


def _empty_page(url: str) -> TransportResponse:
    if "/api/campaigns" in url:
        return _campaigns_page([])
    return _items_page([])


class _FakeTransport:
    """Records every call; replays canned responses (or an empty page by default)."""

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
            return _empty_page(url)
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(
    transport: _FakeTransport | None = None,
    *,
    catalogs: dict[str, str] | None = None,
) -> IterableConnector:
    return IterableConnector(
        API_KEY,
        BASE_URL,
        catalogs=catalogs,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_iterable_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_ITERABLE_API_KEY", "BALT_ITERABLE_BASE_URL"):
        monkeypatch.delenv(name, raising=False)


# --- settings class (1.2) ----------------------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ITERABLE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ITERABLE_BASE_URL", "https://env.iterable.com")
    settings = IterableSettings()  # no connector arguments involved
    assert settings.api_key == "env-api-key"
    assert settings.base_url == "https://env.iterable.com"
    for name, variable in (
        ("api_key", "BALT_ITERABLE_API_KEY"),
        ("base_url", "BALT_ITERABLE_BASE_URL"),
    ):
        description = IterableSettings.model_fields[name].description or ""
        assert variable in description


def test_base_url_defaults_to_us_data_center(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ITERABLE_API_KEY", "env-api-key")
    settings = IterableSettings()
    assert settings.base_url == "https://api.iterable.com"


# --- configuration (1.2) -----------------------------------------------------


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ITERABLE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ITERABLE_BASE_URL", "https://env.iterable.com")
    transport = _FakeTransport()
    list(IterableConnector(transport=transport).extract("campaigns", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "env.iterable.com"
    assert headers["Api-Key"] == "env-api-key"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ITERABLE_API_KEY", "env-api-key")
    monkeypatch.setenv("BALT_ITERABLE_BASE_URL", "https://env.iterable.com")
    transport = _FakeTransport()
    list(_connector(transport).extract("campaigns", WINDOW))
    url, headers = transport.calls[0]
    assert urlparse(url).netloc == "example.iterable.com"
    assert headers["Api-Key"] == API_KEY


def test_missing_config_names_environment_variable() -> None:
    connector = IterableConnector(base_url=BASE_URL, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_ITERABLE_API_KEY"):
        connector.extract("campaigns", WINDOW)


def test_eu_base_url_routes_every_request(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_ITERABLE_API_KEY", API_KEY)
    monkeypatch.setenv("BALT_ITERABLE_BASE_URL", "https://api.eu.iterable.com")
    transport = _FakeTransport()
    connector = IterableConnector(
        catalogs={"product_items": "products"}, transport=transport
    )
    list(connector.extract("campaigns", WINDOW))
    list(connector.extract("product_items", WINDOW))
    assert len(transport.calls) == 2
    for url, headers in transport.calls:
        assert urlparse(url).netloc == "api.eu.iterable.com"
        assert headers["Api-Key"] == API_KEY


# --- streams and catalog binding (1.2) ---------------------------------------


def test_streams_declares_campaigns_plus_one_spec_per_bound_catalog() -> None:
    connector = _connector(catalogs={"product_items": "products", "venues": "venues"})
    assert connector.streams() == (
        CAMPAIGNS_SPEC,
        catalog_items_spec("product_items"),
        catalog_items_spec("venues"),
    )
    bound = catalog_items_spec("product_items")
    assert bound.name == "product_items"
    assert bound.schema.equals(CATALOG_ITEMS_SCHEMA, check_metadata=False)
    assert bound.partition_by == ("event_date",)
    assert bound.write_mode == "overwrite_partition"


def test_streams_without_bindings_is_only_campaigns() -> None:
    assert _connector().streams() == (CAMPAIGNS_SPEC,)


def test_binding_named_campaigns_is_rejected() -> None:
    with pytest.raises(ValueError, match="fixed"):
        _connector(catalogs={"campaigns": "products"})


def test_unknown_stream_lists_declared_names() -> None:
    connector = _connector(catalogs={"product_items": "products"})
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        connector.extract("nope", WINDOW)
    message = str(excinfo.value)
    assert "'campaigns'" in message
    assert "'product_items'" in message


# --- request construction (2.1) ----------------------------------------------


def test_campaigns_request_carries_sort_paging_and_api_key_header() -> None:
    transport = _FakeTransport()
    list(_connector(transport).extract("campaigns", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.scheme == "https"
    assert parsed.netloc == "example.iterable.com"
    assert parsed.path == "/api/campaigns"
    query = parse_qs(parsed.query)
    assert query["page"] == ["1"]
    assert query["pageSize"] == ["1000"]
    assert query["sort"] == ["+createdAt"]
    for call_url, call_headers in transport.calls:
        assert API_KEY not in call_url
        assert call_headers["Api-Key"] == API_KEY


def test_catalog_items_request_path_quotes_catalog_name() -> None:
    transport = _FakeTransport()
    connector = _connector(transport, catalogs={"product_items": "swag/summer"})
    list(connector.extract("product_items", WINDOW))
    url, headers = transport.calls[0]
    parsed = urlparse(url)
    assert parsed.path == "/api/catalogs/swag%2Fsummer/items"
    query = parse_qs(parsed.query)
    assert query["page"] == ["1"]
    assert query["pageSize"] == ["1000"]
    assert headers["Api-Key"] == API_KEY
    assert API_KEY not in url


def test_next_page_url_followed_verbatim() -> None:
    next_url = (
        "https://example.iterable.com/api/campaigns"
        "?page=2&pageSize=1000&sort=%2BcreatedAt&token=abc"
    )
    transport = _FakeTransport(
        [
            _campaigns_page([_campaign(1, _at(10, 5))], next_page_url=next_url),
            _campaigns_page([_campaign(2, _at(10, 15))]),
        ]
    )
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert [row["id"] for row in rows] == [1, 2]
    assert transport.calls[1][0] == next_url


# --- window semantics (spec: half-open filtering) -----------------------------


def test_boundary_campaigns_kept_at_start_dropped_at_end() -> None:
    campaigns = [
        _campaign(1, _at(9, 59)),
        _campaign(2, _at(10, 0)),
        _campaign(3, _at(11, 59)),
        _campaign(4, _at(12, 0)),
    ]
    transport = _FakeTransport([_campaigns_page(campaigns)])
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert [row["id"] for row in rows] == [2, 3]


def test_boundary_catalog_items_kept_at_start_dropped_at_end() -> None:
    items = [
        _item("a-early", _at(9, 59)),
        _item("b-start", _at(10, 0)),
        _item("c-late", _at(11, 59)),
        _item("d-end", _at(12, 0)),
    ]
    transport = _FakeTransport([_items_page(items)])
    connector = _connector(transport, catalogs={"product_items": "products"})
    rows = _rows_of(connector.extract("product_items", WINDOW))
    assert [row["item_id"] for row in rows] == ["b-start", "c-late"]


def test_historical_window_is_independent_of_current_time() -> None:
    window = ExtractWindow(
        start=datetime(2023, 6, 15, tzinfo=UTC),
        end=datetime(2023, 6, 16, tzinfo=UTC),
    )
    campaigns = [
        _campaign(10, _ms(datetime(2023, 6, 15, 8, tzinfo=UTC))),
        _campaign(11, _ms(datetime(2023, 6, 16, 8, tzinfo=UTC))),  # outside the window
    ]
    transport = _FakeTransport([_campaigns_page(campaigns)])
    rows = _rows_of(_connector(transport).extract("campaigns", window))
    assert [row["id"] for row in rows] == [10]
    assert len(transport.calls) == 1


# --- pagination, ordering, batching (2.2) -------------------------------------


def test_multi_page_campaigns_emit_every_record() -> None:
    page1 = _campaigns_page(
        [_campaign(1, _at(10, 5))],
        next_page_url="https://example.iterable.com/api/campaigns"
        "?page=2&pageSize=1000&sort=%2BcreatedAt",
    )
    page2 = _campaigns_page(
        [_campaign(2, _at(10, 15))],
        next_page_url="https://example.iterable.com/api/campaigns"
        "?page=3&pageSize=1000&sort=%2BcreatedAt",
    )
    page3 = _campaigns_page([_campaign(3, _at(11, 45))])
    transport = _FakeTransport([page1, page2, page3])
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert [row["id"] for row in rows] == [1, 2, 3]
    assert len(transport.calls) == 3


def test_campaign_paging_stops_once_past_window_end() -> None:
    page1 = _campaigns_page(
        [_campaign(1, _at(10, 5))],
        next_page_url="https://example.iterable.com/api/campaigns"
        "?page=2&pageSize=1000&sort=%2BcreatedAt",
    )
    page2 = _campaigns_page(
        [_campaign(4, _at(12, 0)), _campaign(5, _at(12, 30))],
        next_page_url="https://example.iterable.com/api/campaigns"
        "?page=3&pageSize=1000&sort=%2BcreatedAt",
    )
    # The queue holds exactly two responses: a third request would raise.
    transport = _FakeTransport([page1, page2])
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert [row["id"] for row in rows] == [1]
    assert len(transport.calls) == 2


def test_catalog_items_page_to_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.iterable.connector._PAGE_SIZE", 2)
    page1 = _items_page([_item("a", _at(10, 5)), _item("b", _at(10, 15))])
    page2 = _items_page([_item("c", _at(10, 45))])  # short page: catalog exhausted
    transport = _FakeTransport([page1, page2])
    connector = _connector(transport, catalogs={"product_items": "products"})
    rows = _rows_of(connector.extract("product_items", WINDOW))
    assert [row["item_id"] for row in rows] == ["a", "b", "c"]
    assert len(transport.calls) == 2
    first = parse_qs(urlparse(transport.calls[0][0]).query)
    second = parse_qs(urlparse(transport.calls[1][0]).query)
    assert first["page"] == ["1"]
    assert second["page"] == ["2"]


def test_catalog_page_arrival_order_does_not_leak(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.iterable.connector._PAGE_SIZE", 2)
    early = [_item("a", _at(10, 5)), _item("b", _at(10, 15))]
    late = [_item("c", _at(10, 45)), _item("d", _at(11, 45))]
    empty = _items_page([])
    forward = _FakeTransport([_items_page(early), _items_page(late), empty])
    shuffled = _FakeTransport([_items_page(late), _items_page(early), empty])
    rows_forward = _rows_of(
        _connector(forward, catalogs={"product_items": "products"}).extract(
            "product_items", WINDOW
        )
    )
    rows_shuffled = _rows_of(
        _connector(shuffled, catalogs={"product_items": "products"}).extract(
            "product_items", WINDOW
        )
    )
    assert rows_forward == rows_shuffled
    assert [row["item_id"] for row in rows_forward] == ["a", "b", "c", "d"]


def test_campaign_order_is_deterministic_under_shuffled_pages() -> None:
    tie_a = _campaign(1, _at(10, 15))
    tie_b = _campaign(2, _at(10, 15))  # createdAt tie broken by id
    late = _campaign(3, _at(10, 45))
    next_url = "https://example.iterable.com/api/campaigns?page=2&pageSize=1000&sort=%2BcreatedAt"
    forward = _FakeTransport(
        [_campaigns_page([tie_a, tie_b], next_page_url=next_url), _campaigns_page([late])]
    )
    shuffled = _FakeTransport(
        [_campaigns_page([tie_b, tie_a], next_page_url=next_url), _campaigns_page([late])]
    )
    rows_forward = _rows_of(_connector(forward).extract("campaigns", WINDOW))
    rows_shuffled = _rows_of(_connector(shuffled).extract("campaigns", WINDOW))
    assert rows_forward == rows_shuffled
    assert [row["id"] for row in rows_forward] == [1, 2, 3]


def test_rows_accumulate_into_batches_of_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.iterable.connector._BATCH_ROWS", 2)
    campaigns = [_campaign(i, _at(10) + i * 60_000) for i in range(1, 6)]
    transport = _FakeTransport([_campaigns_page(campaigns)])
    batches = list(_connector(transport).extract("campaigns", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)


# --- timestamp derivation and flattening (2.3) --------------------------------


def test_epoch_ms_flattening_and_compact_json() -> None:
    window = ExtractWindow(
        start=datetime(2024, 1, 1, tzinfo=UTC),
        end=datetime(2024, 1, 2, tzinfo=UTC),
    )
    campaign = _campaign(7, 1_704_067_200_000)  # 2024-01-01T00:00:00Z
    transport = _FakeTransport([_campaigns_page([campaign])])
    rows = _rows_of(_connector(transport).extract("campaigns", window))
    assert len(rows) == 1
    row = rows[0]
    assert row["created_at"] == datetime(2024, 1, 1, tzinfo=UTC)
    assert row["event_date"] == date(2024, 1, 1)
    assert row["campaign_state"] == campaign["campaignState"]
    assert row["message_medium"] == "email"
    assert row["template_id"] == 778234
    assert row["labels"] == json.dumps(["winter", "launch"], separators=(",", ":"))


def test_catalog_value_rendered_as_compact_json() -> None:
    item = _item("sku-1", _at(10, 30), value={"color": "red", "sizes": ["s", "m"]})
    transport = _FakeTransport([_items_page([item])])
    connector = _connector(transport, catalogs={"product_items": "products"})
    rows = _rows_of(connector.extract("product_items", WINDOW))
    assert rows[0]["catalog_name"] == "products"
    assert rows[0]["value"] == '{"color":"red","sizes":["s","m"]}'
    assert rows[0]["last_modified"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[0]["event_date"] == date(2026, 1, 1)


# --- schema drift and projection (2.2, spec: projection) ----------------------


def test_undeclared_field_added_leaves_stream_unchanged() -> None:
    campaign = _campaign(1, _at(10, 30))
    campaign["favorites"] = ["food"]
    campaign["links"] = {"unnamed": "https://example.com/track/abc"}
    campaign["channels"] = ["email", "push"]
    transport = _FakeTransport([_campaigns_page([campaign])])
    batches = list(_connector(transport).extract("campaigns", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    for name in ("favorites", "links", "channels"):
        assert name not in batches[0].schema.names


def test_5_declared_missing_field_raises_with_zero_batches() -> None:
    campaign = _campaign(1, _at(10, 30))
    del campaign["templateId"]
    transport = _FakeTransport([_campaigns_page([campaign])])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="template_id") as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    assert "'campaigns'" in str(excinfo.value)
    assert emitted == []


def test_catalog_declared_missing_field_raises_with_zero_batches() -> None:
    item = _item("sku-1", _at(10, 30))
    del item["lastModified"]
    transport = _FakeTransport([_items_page([item])])
    connector = _connector(transport, catalogs={"product_items": "products"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="last_modified") as excinfo:
        emitted.extend(connector.extract("product_items", WINDOW))
    assert "'product_items'" in str(excinfo.value)
    assert emitted == []


def test_record_level_sparsity_is_not_schema_drift() -> None:
    full = _campaign(1, _at(10, 30))
    unscheduled = _campaign(2, _at(10, 45))
    del unscheduled["startAt"]  # absent on some records
    untitled = _campaign(3, _at(11, 0), startAt=None, labels=None, endedAt=None)
    transport = _FakeTransport([_campaigns_page([full, unscheduled, untitled])])
    rows = _rows_of(_connector(transport).extract("campaigns", WINDOW))
    assert rows[0]["start_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert rows[1]["start_at"] is None
    assert rows[2]["start_at"] is None
    assert rows[2]["labels"] is None


def test_catalog_value_null_when_api_returns_none() -> None:
    item = _item("sku-1", _at(10, 30), value=None)
    transport = _FakeTransport([_items_page([item])])
    connector = _connector(transport, catalogs={"product_items": "products"})
    rows = _rows_of(connector.extract("product_items", WINDOW))
    assert rows[0]["value"] is None


# --- empty window (spec: zero-row windows) ------------------------------------


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    connector = _connector()  # default fake transport always answers an empty 200 page
    assert list(connector.extract("campaigns", WINDOW)) == []
    table = to_table(CAMPAIGNS_SPEC, connector.extract("campaigns", WINDOW))
    assert table.num_rows == 0
    assert table.schema.equals(CAMPAIGNS_SPEC.schema, check_metadata=False)
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 0}


# --- failure translation (3.1) ------------------------------------------------


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "malformed JSON"),
        ('["not", "an", "object"]', "expected JSON object"),
        ('{"campaigns": "not a list"}', "expected JSON object"),
    ],
)
def test_4_malformed_payload_raises_with_zero_batches(body: str, needle: str) -> None:
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle) as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    assert "/api/campaigns" in str(excinfo.value)
    assert emitted == []


def test_403_rejected_key_raises_api_error_with_status_and_message() -> None:
    transport = _FakeTransport(
        [_error(403, "Forbidden", "API key is invalid or lacks permission.")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(IterableAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert excinfo.value.status == 403
    assert "403" in message
    assert "/api/campaigns" in message
    assert "API key is invalid" in message
    assert "Forbidden" in message
    assert emitted == []  # a failed page emits nothing


def test_404_missing_catalog_surfaces_api_message() -> None:
    transport = _FakeTransport(
        [_error(404, "ResourceNotFoundError", "Catalog 'products' does not exist")]
    )
    connector = _connector(transport, catalogs={"product_items": "products"})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(IterableAPIError) as excinfo:
        emitted.extend(connector.extract("product_items", WINDOW))
    message = str(excinfo.value)
    assert excinfo.value.status == 404
    assert "/api/catalogs/products/items" in message
    assert "does not exist" in message
    assert emitted == []


def test_500_raises_with_status_endpoint_and_context() -> None:
    transport = _FakeTransport(
        [_error(500, "InternalServerError", "Unexpected error. Try again.")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(IterableAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    message = str(excinfo.value)
    assert "500" in message
    assert "/api/campaigns" in message
    assert "Unexpected error. Try again." in message
    assert emitted == []


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("timed out"))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="iterable connection failed") as excinfo:
        emitted.extend(_connector(transport).extract("campaigns", WINDOW))
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
    assert emitted == []


# --- contract acceptance (five-case checklist) --------------------------------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema for every stream."""
    campaigns = [_campaign(1, _at(10, 30)), _campaign(2, _at(11, 30))]
    items = [_item("sku-1", _at(10, 45)), _item("sku-2", _at(11, 15))]
    transport = _FakeTransport([_campaigns_page(campaigns), _items_page(items)])
    connector = _connector(transport, catalogs={"product_items": "products"})
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"campaigns": 2, "product_items": 2}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact ExtractWindow yields identical batches."""
    campaigns = [_campaign(2, _at(11, 30)), _campaign(1, _at(10, 30))]  # arrival ≠ emitted
    transport = _FakeTransport([_campaigns_page(campaigns), _campaigns_page(campaigns)])
    connector = _connector(transport)
    first = _rows_of(connector.extract("campaigns", WINDOW))
    second = _rows_of(connector.extract("campaigns", WINDOW))
    assert first == second
    assert [row["id"] for row in first] == [1, 2]
    assert first[0]["created_at"] == datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
    assert first[0]["event_date"] == date(2026, 1, 1)
