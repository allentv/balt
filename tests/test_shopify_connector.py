"""Unit tests for the Shopify connector: AGENTS.md's five mandated cases.

Every HTTP response is a sanitized inline fixture served through the
injectable transport seam, so no network is involved. The fake applies the
search pre-filter only when asked (``apply_query=True``); by default it
returns everything it stores, which exercises the rule that the client-side
half-open window check — not the server — decides membership.
"""

import json
import re
import urllib.error
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

import balt.connectors.shopify.connector as connector_module
from balt.connectors.shopify import (
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PRODUCTS_SPEC,
    ShopifyAPIError,
    ShopifyConnector,
    ShopifySettings,
    TransportResponse,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

SHOP = "acme.myshopify.com"
TOKEN = "sanitized-access-token"
ENDPOINT = f"https://{SHOP}/admin/api/2026-10/graphql.json"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)
EXPECTED_SEARCH = "updated_at:>='2026-01-01T10:00:00Z' updated_at:<'2026-01-01T12:00:00Z'"


def make_order(node_id: str, updated_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Shopify order node as the GraphQL API returns it."""
    node: dict[str, Any] = {
        "id": f"gid://shopify/Order/{node_id}",
        "name": f"#{node_id}",
        "number": int(node_id),
        "email": "customer@example.com",
        "customer": {"id": f"gid://shopify/Customer/{node_id}"},
        "createdAt": "2026-01-01T09:00:00Z",
        "updatedAt": updated_at,
        "processedAt": "2026-01-01T09:05:00Z",
        "cancelledAt": None,
        "closedAt": None,
        "currencyCode": "USD",
        "displayFinancialStatus": "paid",
        "displayFulfillmentStatus": "fulfilled",
        "test": False,
        "tags": ["priority"],
        "totalPriceSet": {"shopMoney": {"amount": "120.50", "currencyCode": "USD"}},
    }
    node.update(overrides)
    return node


def make_product(node_id: str, updated_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Shopify product node as the GraphQL API returns it."""
    node: dict[str, Any] = {
        "id": f"gid://shopify/Product/{node_id}",
        "title": "Fresh Tee",
        "handle": "fresh-tee",
        "status": "ACTIVE",
        "vendor": "Acme",
        "productType": "Shirt",
        "tags": ["summer"],
        "publishedAt": "2026-01-01T08:00:00Z",
        "createdAt": "2026-01-01T08:00:00Z",
        "updatedAt": updated_at,
    }
    node.update(overrides)
    return node


def make_customer(node_id: str, updated_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized Shopify customer node as the GraphQL API returns it."""
    node: dict[str, Any] = {
        "id": f"gid://shopify/Customer/{node_id}",
        "firstName": "Ada",
        "lastName": "Lovelace",
        "phone": "+15550100",
        "defaultEmailAddress": {"emailAddress": "ada@example.com"},
        "numberOfOrders": 4,  # UnsignedInt64 may serialize as a JSON number…
        "amountSpent": {"amount": "240.00", "currencyCode": "USD"},
        "state": "ENABLED",
        "tags": ["vip"],
        "createdAt": "2026-01-01T07:00:00Z",
        "updatedAt": updated_at,
    }
    node.update(overrides)
    return node


#: Stored records per connection for the default fake (all inside WINDOW).
STORED: dict[str, list[dict[str, Any]]] = {
    "orders": [
        make_order("1001", "2026-01-01T10:30:00Z"),
        make_order("1002", "2026-01-01T11:30:00Z"),
    ],
    "products": [make_product("2001", "2026-01-01T10:45:00Z")],
    "customers": [make_customer("3001", "2026-01-01T11:00:00Z")],
}


def _connection_of(query: str) -> str:
    for name in ("orders", "products", "customers"):
        if f"{name}(" in query:
            return name
    raise AssertionError(f"no connection in query document: {query!r}")


def _parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class _FakeTransport:
    """Canned GraphQL endpoint honoring cursor pagination over its stored records.

    ``apply_query=True`` simulates a server that honors the
    ``updated_at:>='…' updated_at:<'…'`` pre-filter; the default returns
    every stored record regardless, proving the client-side check decides.
    ``responses`` replays fixed HTTP responses instead (error-path tests).
    """

    def __init__(
        self,
        records: dict[str, list[dict[str, Any]]] | None = None,
        *,
        page_size: int = 250,
        apply_query: bool = False,
        responses: list[TransportResponse] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.records = records if records is not None else STORED
        self.page_size = page_size
        self.apply_query = apply_query
        self._responses = responses
        self._error = error
        self.calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    def __call__(self, url: str, headers: Mapping[str, str], body: bytes | None) -> TransportResponse:
        assert body is not None, "the connector always POSTs a JSON document"
        document = json.loads(body)
        self.calls.append((url, dict(headers), document))
        if self._error is not None:
            raise self._error
        if self._responses is not None:
            if not self._responses:
                raise AssertionError(f"unexpected transport call: {url}")
            return self._responses.pop(0)
        connection = _connection_of(document["query"])
        variables = document["variables"]
        records = self.records.get(connection, [])
        if self.apply_query:
            match = re.search(r"updated_at:>='([^']+)' updated_at:<'([^']+)'", variables["query"])
            assert match is not None, variables["query"]
            low, high = _parse_ts(match.group(1)), _parse_ts(match.group(2))
            records = [
                record
                for record in records
                if low <= _parse_ts(record["updatedAt"]) < high
            ]
        after = variables.get("after")
        start = int(after) if after is not None else 0
        chunk = records[start : start + self.page_size]
        stop = start + len(chunk)
        has_next = stop < len(records)
        payload = {
            "data": {
                connection: {
                    "nodes": chunk,
                    "pageInfo": {
                        "hasNextPage": has_next,
                        "endCursor": str(stop) if has_next else None,
                    },
                }
            }
        }
        return TransportResponse(status=200, body=json.dumps(payload))


def _connector(transport: _FakeTransport | None = None) -> ShopifyConnector:
    return ShopifyConnector(SHOP, TOKEN, transport=transport or _FakeTransport())


def _rows(
    connector: ShopifyConnector, stream: str = "orders", window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_SHOPIFY_SHOP", raising=False)
    monkeypatch.delenv("BALT_SHOPIFY_ACCESS_TOKEN", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_returns_exactly_the_three_declared_specs() -> None:
    assert _connector().streams() == (ORDERS_SPEC, PRODUCTS_SPEC, CUSTOMERS_SPEC)


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=pa.schema([pa.field("ts", pa.timestamp("us"))]))


def test_stream_spec_rejects_partition_column_missing_from_schema() -> None:
    with pytest.raises(ValueError, match="not in schema"):
        StreamSpec(name="bad", schema=ORDERS_SPEC.schema, partition_by=("nope",))


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SHOPIFY_SHOP", "env.myshopify.com")
    monkeypatch.setenv("BALT_SHOPIFY_ACCESS_TOKEN", "env-token")
    settings = ShopifySettings()  # no connector arguments involved
    assert settings.shop == "env.myshopify.com"
    assert settings.access_token == "env-token"
    assert "BALT_SHOPIFY_SHOP" in (ShopifySettings.model_fields["shop"].description or "")
    assert (
        "BALT_SHOPIFY_ACCESS_TOKEN"
        in (ShopifySettings.model_fields["access_token"].description or "")
    )


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SHOPIFY_SHOP", "env.myshopify.com")
    monkeypatch.setenv("BALT_SHOPIFY_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport()
    ShopifyConnector(transport=transport).extract("orders", WINDOW)  # raises on failure
    url, headers, _document = transport.calls[0]
    assert url.startswith("https://env.myshopify.com/admin/api/2026-10/graphql.json")
    assert headers["X-Shopify-Access-Token"] == "env-token"


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_SHOPIFY_SHOP", "env.myshopify.com")
    monkeypatch.setenv("BALT_SHOPIFY_ACCESS_TOKEN", "env-token")
    transport = _FakeTransport()
    ShopifyConnector(SHOP, TOKEN, transport=transport).extract("orders", WINDOW)
    url, headers, _document = transport.calls[0]
    assert url == ENDPOINT
    assert headers["X-Shopify-Access-Token"] == TOKEN


def test_missing_shop_names_environment_variable() -> None:
    connector = ShopifyConnector(access_token=TOKEN, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_SHOPIFY_SHOP"):
        connector.extract("orders", WINDOW)


def test_missing_access_token_names_environment_variable() -> None:
    connector = ShopifyConnector(shop=SHOP, transport=_FakeTransport())
    with pytest.raises(ValueError, match="BALT_SHOPIFY_ACCESS_TOKEN"):
        connector.extract("orders", WINDOW)


def test_shop_normalization_strips_scheme_and_trailing_slash() -> None:
    transport = _FakeTransport()
    ShopifyConnector(f"https://{SHOP}/", TOKEN, transport=transport).extract("orders", WINDOW)
    assert transport.calls[0][0] == ENDPOINT


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("checkouts", WINDOW)
    assert "orders" in str(excinfo.value)


# --- request construction (2.1, 2.2) ---------------------------------------


@pytest.mark.parametrize("stream", ["orders", "products", "customers"])
def test_query_document_and_search_pre_filter_construction(stream: str) -> None:
    transport = _FakeTransport()
    _connector(transport).extract(stream, WINDOW)
    url, headers, document = transport.calls[0]
    assert url == ENDPOINT
    assert set(document) == {"query", "variables"}  # read-only: no mutation member
    assert "mutation" not in document["query"]
    assert "sortKey: UPDATED_AT" in document["query"]
    assert document["variables"]["query"] == EXPECTED_SEARCH
    assert document["variables"]["first"] == 250


def test_token_header_carried_on_every_request() -> None:
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1001", "2026-01-01T10:15:00Z"),
                make_order("1002", "2026-01-01T10:45:00Z"),
                make_order("1003", "2026-01-01T11:15:00Z"),
            ]
        },
        page_size=1,
    )
    rows = _rows(_connector(transport))
    assert len(rows) == 3
    assert len(transport.calls) == 3
    for _url, headers, _document in transport.calls:
        assert headers["X-Shopify-Access-Token"] == TOKEN
        assert headers["Content-Type"] == "application/json"


def test_cursor_loop_advances_end_cursor_and_terminates() -> None:
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1001", "2026-01-01T10:15:00Z"),
                make_order("1002", "2026-01-01T10:45:00Z"),
                make_order("1003", "2026-01-01T11:15:00Z"),
            ]
        },
        page_size=1,
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1001", "#1002", "#1003"]
    cursors = [document["variables"].get("after") for _u, _h, document in transport.calls]
    assert cursors == [None, "1", "2"]  # first page un-cursed, then endCursor of each page


# --- window semantics (2.2) -------------------------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    # The fake returns everything; only the client-side [start, end) check decides.
    transport = _FakeTransport(
        {
            "orders": [
                make_order("959", "2026-01-01T09:59:00Z"),
                make_order("1000", "2026-01-01T10:00:00Z"),
                make_order("1159", "2026-01-01T11:59:00Z"),
                make_order("1200", "2026-01-01T12:00:00Z"),
            ]
        }
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1000", "#1159"]


def test_server_honored_pre_filter_still_yields_exact_window() -> None:
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1000", "2026-01-01T10:00:00Z"),
                make_order("1200", "2026-01-01T12:00:00Z"),
            ]
        },
        apply_query=True,
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1000"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2026, 6, 1, tzinfo=UTC),
        end=datetime(2026, 6, 2, tzinfo=UTC),
    )
    transport = _FakeTransport(
        {"orders": [make_order("6001", "2026-06-01T12:00:00Z")]}
    )
    rows = _rows(_connector(transport), window=historical)
    assert [row["name"] for row in rows] == ["#6001"]


def test_null_updated_at_excludes_record_without_error() -> None:
    transport = _FakeTransport(
        {"orders": [make_order("1001", None), make_order("1002", "2026-01-01T11:00:00Z")]}
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1002"]


def test_event_date_derived_from_updated_at() -> None:
    rows = _rows(_connector())
    for row in rows:
        assert row["event_date"] == row["updated_at"].date()
        assert row["event_date"] == date(2026, 1, 1)


def test_projection_matches_declared_columns_exactly() -> None:
    rows = _rows(_connector())
    assert rows[0] == {
        "id": "gid://shopify/Order/1001",
        "name": "#1001",
        "number": 1001,
        "email": "customer@example.com",
        "customer_id": "gid://shopify/Customer/1001",
        "created_at": datetime(2026, 1, 1, 9, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "processed_at": datetime(2026, 1, 1, 9, 5, tzinfo=UTC),
        "cancelled_at": None,
        "closed_at": None,
        "currency_code": "USD",
        "financial_status": "paid",
        "fulfillment_status": "fulfilled",
        "test": False,
        "tags": ["priority"],
        "total_price": "120.50",
        "event_date": date(2026, 1, 1),
    }


def test_products_and_customers_projection_shapes() -> None:
    connector = _connector()
    product = _rows(connector, "products")[0]
    assert product["product_type"] == "Shirt"
    assert product["published_at"] == datetime(2026, 1, 1, 8, tzinfo=UTC)
    customer = _rows(connector, "customers")[0]
    assert customer["email"] == "ada@example.com"
    assert customer["number_of_orders"] == "4"  # UnsignedInt64 kept a string
    assert customer["amount_spent"] == "240.00"


def test_rows_sorted_by_updated_at_then_id() -> None:
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1002", "2026-01-01T10:30:00Z"),
                make_order("1001", "2026-01-01T10:30:00Z"),
            ]
        }
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1001", "#1002"]


# --- deduplication, splitting, batching (2.2) ------------------------------


def test_redelivered_node_emitted_exactly_once() -> None:
    original = make_order("1001", "2026-01-01T10:30:00Z")
    shifted = make_order("1001", "2026-01-01T10:30:00Z", note="edited mid-scan")
    transport = _FakeTransport(
        {"orders": [original, make_order("1002", "2026-01-01T10:45:00Z"), shifted]},
        page_size=1,
    )
    rows = _rows(_connector(transport))
    assert len(transport.calls) == 3  # the duplicate really was delivered again
    assert [row["name"] for row in rows] == ["#1001", "#1002"]


def test_pagination_cap_splits_window_emitting_each_record_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(connector_module, "_MAX_PAGE_NODES", 2)
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1001", "2026-01-01T10:15:00Z"),
                make_order("1002", "2026-01-01T10:45:00Z"),
                make_order("1003", "2026-01-01T11:15:00Z"),
                make_order("1004", "2026-01-01T11:45:00Z"),
            ]
        },
        page_size=1,
        apply_query=True,
    )
    rows = _rows(_connector(transport))
    assert [row["name"] for row in rows] == ["#1001", "#1002", "#1003", "#1004"]
    queries = [document["variables"]["query"] for _u, _h, document in transport.calls]
    midpoint_split = "updated_at:>='2026-01-01T10:00:00Z' updated_at:<'2026-01-01T11:00:00Z'"
    assert midpoint_split in queries  # the original window really was split at 11:00


def test_split_depth_exhausted_raises_naming_window_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(connector_module, "_MAX_PAGE_NODES", 1)
    monkeypatch.setattr(connector_module, "_MAX_SPLIT_DEPTH", 0)
    transport = _FakeTransport(
        {
            "orders": [
                make_order("1001", "2026-01-01T10:15:00Z"),
                make_order("1002", "2026-01-01T10:45:00Z"),
            ]
        },
        page_size=1,
        apply_query=True,
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ShopifyAPIError, match="split depth") as excinfo:
        emitted.extend(_connector(transport).extract("orders", WINDOW))
    assert "2026-01-01T10:00:00" in str(excinfo.value)  # names the window
    assert emitted == []


def test_batch_flush_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connector_module, "_BATCH_ROWS", 2)
    transport = _FakeTransport(
        {
            "orders": [
                make_order(str(1000 + index), f"2026-01-01T10:{index:02d}:00Z")
                for index in range(5)
            ]
        }
    )
    batches = list(_connector(transport).extract("orders", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(ORDERS_SPEC.schema, check_metadata=False) for batch in batches)


# --- schema drift (2.3 case 5) ---------------------------------------------


def test_undeclared_source_fields_are_dropped() -> None:
    transport = _FakeTransport(
        {
            "orders": [
                make_order(
                    "1001",
                    "2026-01-01T10:30:00Z",
                    noteField="added after the spec was declared",
                    campaign={"id": "gid://shopify/Campaign/1"},
                )
            ]
        }
    )
    row = _rows(_connector(transport))[0]
    assert set(row) == set(ORDERS_SPEC.schema.names)


def test_missing_declared_column_raises_with_zero_batches() -> None:
    product = make_product("2001", "2026-01-01T10:45:00Z")
    del product["title"]
    transport = _FakeTransport({"products": [product]})
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_connector(transport).extract("products", WINDOW))
    assert "products" in str(excinfo.value)
    assert "title" in str(excinfo.value)
    assert emitted == []


def test_null_intermediate_is_null_column_not_missing_column() -> None:
    # ``customer: null`` is present-with-null (GraphQL), not a schema violation.
    transport = _FakeTransport(
        {"orders": [make_order("1001", "2026-01-01T10:30:00Z", customer=None)]}
    )
    row = _rows(_connector(transport))[0]
    assert row["customer_id"] is None


# --- failure translation (2.1, 2.3 case 4) ---------------------------------


@pytest.mark.parametrize("status", [401, 403])
def test_rejected_token_raises_actionable_error_with_zero_batches(
    status: int,
) -> None:
    transport = _FakeTransport(
        responses=[TransportResponse(status=status, body='{"errors": [{"message": "Unauthorized"}]}')]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ShopifyAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("orders", WINDOW))
    message = str(excinfo.value)
    assert str(status) in message
    assert ENDPOINT in message
    assert "BALT_SHOPIFY_ACCESS_TOKEN" in message
    assert emitted == []


@pytest.mark.parametrize("code", ["THROTTLED", "MAX_COST_EXCEEDED"])
def test_graphql_errors_in_http_200_raise_without_retry(code: str) -> None:
    extensions: dict[str, Any] = {"code": code}
    if code == "THROTTLED":
        extensions["cost"] = {"throttleStatus": {"currentlyAvailable": 0, "restoreRate": 100}}
    body = json.dumps({"errors": [{"message": "Throttled", "extensions": extensions}]})
    transport = _FakeTransport(responses=[TransportResponse(status=200, body=body)])
    with pytest.raises(ShopifyAPIError) as excinfo:
        _connector(transport).extract("orders", WINDOW)
    message = str(excinfo.value)
    assert "orders" in message
    assert code in message
    if code == "THROTTLED":
        assert "currentlyAvailable=0" in message  # throttle telemetry included
    assert len(transport.calls) == 1  # no in-process retry


def test_transport_failure_raises_chained_connection_error() -> None:
    transport = _FakeTransport(error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="Shopify request") as excinfo:
        _connector(transport).extract("orders", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)
    assert "name resolution failed" in str(excinfo.value.__cause__)


def test_malformed_json_body_raises_value_error_naming_stream() -> None:
    transport = _FakeTransport(
        responses=[TransportResponse(status=200, body="<html>not json</html>")]
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="malformed JSON") as excinfo:
        emitted.extend(_connector(transport).extract("orders", WINDOW))
    assert "orders" in str(excinfo.value)
    assert emitted == []


def test_response_without_expected_connection_raises() -> None:
    transport = _FakeTransport(
        responses=[TransportResponse(status=200, body='{"data": {}}')]
    )
    with pytest.raises(ValueError, match="orders"):
        _connector(transport).extract("orders", WINDOW)


# --- contract acceptance (AGENTS.md's five mandated cases) -----------------


def test_1_populated_window_matches_spec_schema() -> None:
    """Case 1 — populated window matching spec.schema for all three streams."""
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"orders": 2, "products": 1, "customers": 1}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(_FakeTransport({}))
    assert list(connector.extract("orders", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"orders": 0, "products": 0, "customers": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector()
    first = list(connector.extract("orders", WINDOW))
    second = list(connector.extract("orders", WINDOW))
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))
    assert pa.Table.from_batches(first).num_rows == 2
