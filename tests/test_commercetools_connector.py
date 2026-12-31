"""Unit tests for the Commercetools connector: AGENTS.md's five mandated cases + paging.

All HTTP goes through ``FakeTransport``, a canned implementation of the token
endpoint and the three paged data endpoints with the real API's semantics:
a strict millisecond ``where`` pre-filter (``createdAt > "..." and createdAt < "..."``
— the server may over-include ≤ 1 ms per edge, so only the connector's exact
client-side ``[start, end)`` re-check decides membership), ``sort=createdAt asc``
+ ``sort=id asc``, ``limit=500``, ``offset``, ``withTotal=false``, and
``{"results": [...]}`` bodies. Fixtures are sanitized inline payloads; no
network is ever touched.
"""

import base64
import io
import json
import re
import urllib.error
import urllib.parse
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Any

import pyarrow as pa
import pytest

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.commercetools import (
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PRODUCTS_SPEC,
    CommercetoolsAPIError,
    CommercetoolsConnector,
    CommercetoolsSettings,
)
from balt.testing import assert_connector_contract

PROJECT_KEY = "acme"
REGION = "us-central1.gcp"
CLIENT_ID = "sanitized-client-id"
CLIENT_SECRET = "sanitized-client-secret"
TOKEN = "sanitized-access-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)

_EPOCH = datetime.min.replace(tzinfo=UTC)
_WHERE_RE = re.compile(r'createdAt > "([^"]+)" and createdAt < "([^"]+)"')


def _instant(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None  # unparseable: pass through, the connector must fail on it


def make_product(product_id: str, created_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized commercetools Product payload; ``overrides`` inject gaps or extras."""
    product: dict[str, Any] = {
        "id": product_id,
        "version": 1,
        "createdAt": created_at,
        "lastModifiedAt": created_at,
        "productType": {"id": "pt-1"},
        "masterData": {
            "published": True,
            "hasStagedChanges": False,
            "current": {
                "name": {"en": f"Product {product_id}"},
                "slug": {"en": f"product-{product_id}"},
            },
        },
        # undeclared source fields: must never reach the emitted stream
        "categoryRef": {"id": "cat-1"},
        "inventory": {"sku": "SKU-1"},
    }
    product.update(overrides)
    return product


def make_order(order_id: str, created_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized commercetools Order payload."""
    order: dict[str, Any] = {
        "id": order_id,
        "version": 2,
        "createdAt": created_at,
        "lastModifiedAt": created_at,
        "orderState": "Open",
        "totalPrice": {"centAmount": 1999, "currencyCode": "USD"},
        "lineItems": [{"id": "li-1"}, {"id": "li-2"}],
        # undeclared optional fields: dropped by projection
        "orderNumber": f"ON-{order_id}",
        "customerEmail": "buyer@example.com",
    }
    order.update(overrides)
    return order


def make_customer(customer_id: str, created_at: str | None, **overrides: Any) -> dict[str, Any]:
    """One sanitized commercetools Customer payload."""
    customer: dict[str, Any] = {
        "id": customer_id,
        "version": 3,
        "createdAt": created_at,
        "lastModifiedAt": created_at,
        "email": f"{customer_id}@example.com",
        "isEmailVerified": True,
        "addresses": [{"id": "addr-1"}],
        "authenticationMode": "Password",
        # undeclared optional field: dropped by projection
        "lastName": "Example",
    }
    customer.update(overrides)
    return customer


BOUNDARY_PRODUCTS = [
    make_product("p-0959", "2026-06-01T09:59:00.000Z"),
    # over-include probe: the server's strict bound returns this (09:59:59.9996
    # > 09:59:59.999) but the exact client-side [10:00, 12:00) check must drop it
    make_product("p-0959x", "2026-06-01T09:59:59.999600Z"),
    make_product("p-1000", "2026-06-01T10:00:00.000Z"),
    make_product("p-1030", "2026-06-01T10:30:00.000Z"),
    make_product("p-1159", "2026-06-01T11:59:00.000Z"),
    make_product("p-1200", "2026-06-01T12:00:00.000Z"),
]
BOUNDARY_ORDERS = [
    make_order("o-0959", "2026-06-01T09:59:00.000Z"),
    make_order("o-1000", "2026-06-01T10:00:00.000Z"),
    make_order("o-1030", "2026-06-01T10:30:00.000Z"),
    make_order("o-1159", "2026-06-01T11:59:00.000Z"),
    make_order("o-1200", "2026-06-01T12:00:00.000Z"),
]
BOUNDARY_CUSTOMERS = [
    make_customer("c-0959", "2026-06-01T09:59:00.000Z"),
    make_customer("c-1000", "2026-06-01T10:00:00.000Z"),
    make_customer("c-1030", "2026-06-01T10:30:00.000Z"),
    make_customer("c-1159", "2026-06-01T11:59:00.000Z"),
    make_customer("c-1200", "2026-06-01T12:00:00.000Z"),
]
# 3 of the products/orders/customers records fall inside WINDOW
POPULATED_COUNTS = {"products": 3, "orders": 3, "customers": 3}


def _http_error(
    url: str, code: int, body: bytes, headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    message = Message()
    for key, value in (headers or {}).items():
        message[key] = value
    return urllib.error.HTTPError(url, code, "Error", message, io.BytesIO(body))


class FakeTransport:
    """Canned token + paged data endpoints honoring the real API's paging rules.

    The data side parses the strict millisecond ``where`` pre-filter, keeps the
    records it would return in ``(createdAt, id)`` order, and slices
    ``offset : offset + limit`` out of ``results``. Records with a null/absent
    ``createdAt`` pass through the filter so the client-side null exclusion is
    exercised. ``always_full_page`` feeds the offset-ceiling split tests by
    answering every page at full ``limit``.
    """

    def __init__(
        self,
        products: list[dict[str, Any]] | None = None,
        orders: list[dict[str, Any]] | None = None,
        customers: list[dict[str, Any]] | None = None,
        *,
        token_body: bytes = b'{"access_token": "sanitized-access-token", "token_type": "Bearer", "expires_in": 172800}',
        token_error: BaseException | None = None,
        data_error: BaseException | None = None,
        raw_body: bytes | None = None,
        url_error: BaseException | None = None,
        always_full_page: bool = False,
    ) -> None:
        self._prepared: dict[str, list[tuple[datetime | None, dict[str, Any]]]] = {}
        for resource, records in (("products", products), ("orders", orders), ("customers", customers)):
            prepared = [(_instant(record.get("createdAt")), record) for record in records or []]
            prepared.sort(key=lambda pair: (pair[0] is None, pair[0] or _EPOCH, pair[1]["id"]))
            self._prepared[resource] = prepared
        self._token_body = token_body
        self._token_error = token_error
        self._data_error = data_error
        self._raw_body = raw_body
        self._url_error = url_error
        self._always_full_page = always_full_page
        self.token_calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
        self.data_calls: list[tuple[str, dict[str, str]]] = []

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if self._url_error is not None:
            raise self._url_error
        if url.endswith("/oauth/token"):
            self.token_calls.append((method, url, dict(headers), body))
            if self._token_error is not None:
                raise self._token_error
            return self._token_body
        self.data_calls.append((url, dict(headers)))
        if self._data_error is not None:
            raise self._data_error
        if self._raw_body is not None:
            return self._raw_body
        parsed = urllib.parse.urlparse(url)
        resource = parsed.path.rsplit("/", 1)[-1]
        query = urllib.parse.parse_qs(parsed.query)
        limit = int(query["limit"][0])
        if self._always_full_page:
            sample = self._prepared.get(resource) or []
            if not sample:
                raise AssertionError(f"always_full_page needs a sample record for {resource}")
            record = sample[0][1]
            return json.dumps({"results": [dict(record) for _ in range(limit)]}).encode()
        match = _WHERE_RE.fullmatch(query["where"][0])
        if match is None:
            raise AssertionError(f"unexpected where predicate: {query['where'][0]}")
        lower, upper = _instant(match.group(1)), _instant(match.group(2))
        if lower is None or upper is None:
            raise AssertionError("where bounds must be ISO-8601 instants")
        kept = [
            record
            for ts, record in self._prepared.get(resource, [])
            if ts is None or lower < ts < upper  # strict server semantics, like the real API
        ]
        offset = int(query["offset"][0])
        return json.dumps({"results": kept[offset : offset + limit]}).encode()


def _connector(transport: FakeTransport) -> CommercetoolsConnector:
    return CommercetoolsConnector(
        project_key=PROJECT_KEY,
        region=REGION,
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
        transport=transport,
    )


def _rows(
    connector: CommercetoolsConnector, stream: str, window: ExtractWindow = WINDOW
) -> list[dict[str, Any]]:
    return [row for batch in connector.extract(stream, window) for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "BALT_COMMERCETOOLS_PROJECT_KEY",
        "BALT_COMMERCETOOLS_REGION",
        "BALT_COMMERCETOOLS_CLIENT_ID",
        "BALT_COMMERCETOOLS_CLIENT_SECRET",
        "BALT_COMMERCETOOLS_SCOPE",
    ):
        monkeypatch.delenv(name, raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_declare_products_orders_customers() -> None:
    connector = CommercetoolsConnector()  # streams() needs no configuration
    assert connector.streams() == (PRODUCTS_SPEC, ORDERS_SPEC, CUSTOMERS_SPEC)
    assert [spec.name for spec in connector.streams()] == ["products", "orders", "customers"]
    for spec in connector.streams():
        assert spec.primary_key == ("id",)
        assert spec.partition_by == ("event_date",)
        assert spec.write_mode == "overwrite_partition"
        assert spec.schema.get_field_index("event_date") >= 0
        assert spec.schema.get_field_index("created_at") >= 0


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
    monkeypatch.setenv("BALT_COMMERCETOOLS_PROJECT_KEY", "env-project")
    monkeypatch.setenv("BALT_COMMERCETOOLS_REGION", "eu-central-1.aws")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_SECRET", "env-client-secret")
    monkeypatch.setenv("BALT_COMMERCETOOLS_SCOPE", "view_products:env-project")
    settings = CommercetoolsSettings()  # no connector involved: pure env load
    assert settings.project_key == "env-project"
    assert settings.region == "eu-central-1.aws"
    assert settings.client_id == "env-client-id"
    assert settings.client_secret == "env-client-secret"
    assert settings.scope == "view_products:env-project"
    for field_name, env_var in (
        ("project_key", "BALT_COMMERCETOOLS_PROJECT_KEY"),
        ("region", "BALT_COMMERCETOOLS_REGION"),
        ("client_id", "BALT_COMMERCETOOLS_CLIENT_ID"),
        ("client_secret", "BALT_COMMERCETOOLS_CLIENT_SECRET"),
        ("scope", "BALT_COMMERCETOOLS_SCOPE"),
    ):
        description = CommercetoolsSettings.model_fields[field_name].description or ""
        assert env_var in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_COMMERCETOOLS_PROJECT_KEY", "env-project")
    monkeypatch.setenv("BALT_COMMERCETOOLS_REGION", "eu-central-1.aws")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    list(CommercetoolsConnector(transport=transport).extract("products", WINDOW))
    _method, token_url, _headers, _body = transport.token_calls[0]
    assert token_url == "https://auth.eu-central-1.aws.commercetools.com/oauth/token"
    assert transport.data_calls[0][0].startswith(
        "https://api.eu-central-1.aws.commercetools.com/env-project/products"
    )


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_COMMERCETOOLS_PROJECT_KEY", "env-project")
    monkeypatch.setenv("BALT_COMMERCETOOLS_REGION", "eu-central-1.aws")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_ID", "env-client-id")
    monkeypatch.setenv("BALT_COMMERCETOOLS_CLIENT_SECRET", "env-client-secret")
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    connector = CommercetoolsConnector(
        project_key=PROJECT_KEY,
        region=REGION,
        client_id=CLIENT_ID,
        client_secret="ctor-secret",
        transport=transport,
    )
    list(connector.extract("products", WINDOW))
    _method, token_url, headers, _body = transport.token_calls[0]
    assert token_url == f"https://auth.{REGION}.commercetools.com/oauth/token"
    expected = base64.b64encode(f"{CLIENT_ID}:ctor-secret".encode()).decode("ascii")
    assert headers["Authorization"] == f"Basic {expected}"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({}, "BALT_COMMERCETOOLS_PROJECT_KEY"),
        ({"project_key": PROJECT_KEY}, "BALT_COMMERCETOOLS_REGION"),
        ({"project_key": PROJECT_KEY, "region": REGION}, "BALT_COMMERCETOOLS_CLIENT_ID"),
        (
            {"project_key": PROJECT_KEY, "region": REGION, "client_id": CLIENT_ID},
            "BALT_COMMERCETOOLS_CLIENT_SECRET",
        ),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = CommercetoolsConnector(**config, transport=FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("products", WINDOW)  # raises before any token request


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        CommercetoolsConnector().extract("events", WINDOW)
    assert "'products'" in str(excinfo.value)
    assert "'orders'" in str(excinfo.value)
    assert "'customers'" in str(excinfo.value)


# --- token exchange and request construction (2.1, 2.2, 3.1) ----------------


def test_token_request_shape() -> None:
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    list(_connector(transport).extract("products", WINDOW))
    method, url, headers, body = transport.token_calls[0]
    assert method == "POST"
    assert url == f"https://auth.{REGION}.commercetools.com/oauth/token"
    assert headers["Content-Type"] == "application/x-www-form-urlencoded"
    expected = base64.b64encode(f"{CLIENT_ID}:{CLIENT_SECRET}".encode()).decode("ascii")
    assert headers["Authorization"] == f"Basic {expected}"
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert form["grant_type"] == ["client_credentials"]
    assert form["scope"] == [f"manage_project:{PROJECT_KEY}"]  # default catch-all scope


def test_token_scope_overridden_via_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_COMMERCETOOLS_SCOPE", "view_products:acme")
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    list(_connector(transport).extract("products", WINDOW))
    _method, _url, _headers, body = transport.token_calls[0]
    assert body is not None
    form = urllib.parse.parse_qs(body.decode())
    assert form["scope"] == ["view_products:acme"]


def test_one_token_per_extract_call() -> None:
    transport = FakeTransport(
        products=[
            make_product(f"p-{i:04d}", (WINDOW.start + timedelta(seconds=i)).isoformat())
            for i in range(1200)
        ]
    )
    list(_connector(transport).extract("products", WINDOW))
    assert len(transport.token_calls) == 1  # one token even though three pages were fetched
    assert len(transport.data_calls) == 3  # 500 + 500 + 200, then a short page stops


def test_query_string_construction() -> None:
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    list(_connector(transport).extract("products", WINDOW))
    url, headers = transport.data_calls[0]
    parsed = urllib.parse.urlparse(url)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == (
        f"https://api.{REGION}.commercetools.com/{PROJECT_KEY}/products"
    )
    query = urllib.parse.parse_qs(parsed.query)
    assert query["where"] == [
        'createdAt > "2026-06-01T09:59:59.999Z" and createdAt < "2026-06-01T12:00:00.000Z"'
    ]
    assert query["sort"] == ["createdAt asc", "id asc"]
    assert query["limit"] == ["500"]
    assert query["offset"] == ["0"]
    assert query["withTotal"] == ["false"]
    assert headers["Authorization"] == f"Bearer {TOKEN}"


def test_where_bounds_use_millisecond_precision_and_ceil_end() -> None:
    window = ExtractWindow(
        start=datetime(2026, 6, 1, 10, 0, 0, 250, tzinfo=UTC),
        end=datetime(2026, 6, 1, 12, 0, 0, 500, tzinfo=UTC),
    )
    transport = FakeTransport(products=BOUNDARY_PRODUCTS)
    list(_connector(transport).extract("products", window))
    query = urllib.parse.parse_qs(urllib.parse.urlparse(transport.data_calls[0][0]).query)
    # start − 1 ms floors to the previous whole millisecond; end ceils upward
    assert query["where"] == [
        'createdAt > "2026-06-01T09:59:59.999Z" and createdAt < "2026-06-01T12:00:00.001Z"'
    ]


# --- window semantics and pagination (3.1) ----------------------------------


def test_half_open_window_filters_both_boundaries() -> None:
    transport = FakeTransport(BOUNDARY_PRODUCTS, BOUNDARY_ORDERS, BOUNDARY_CUSTOMERS)
    connector = _connector(transport)
    assert [row["id"] for row in _rows(connector, "products")] == ["p-1000", "p-1030", "p-1159"]
    assert [row["id"] for row in _rows(connector, "orders")] == ["o-1000", "o-1030", "o-1159"]
    assert [row["id"] for row in _rows(connector, "customers")] == ["c-1000", "c-1030", "c-1159"]


def test_historical_window_is_independent_of_now() -> None:
    historical = ExtractWindow(
        start=datetime(2024, 3, 5, tzinfo=UTC), end=datetime(2024, 3, 6, tzinfo=UTC)
    )
    products = [
        make_product("old-1", "2024-03-05T12:00:00.000Z"),
        make_product("old-2", "2024-03-06T12:00:00.000Z"),
        make_product("new-1", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(products=products)), "products", historical)
    assert [row["id"] for row in rows] == ["old-1"]


def test_null_window_time_excludes_record() -> None:
    products = [
        make_product("p-null", None),
        make_product("p-1030", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(products=products)), "products")
    assert [row["id"] for row in rows] == ["p-1030"]


def test_short_page_ends_pagination() -> None:
    products = [
        make_product(f"p-{i:04d}", (WINDOW.start + timedelta(seconds=i)).isoformat())
        for i in range(1200)
    ]
    transport = FakeTransport(products=products)
    rows = _rows(_connector(transport), "products")
    assert len(transport.data_calls) == 3  # 500 + 500 + 200 (short) -> stop
    assert [row["id"] for row in rows] == [f"p-{i:04d}" for i in range(1200)]


def test_time_ties_break_on_id() -> None:
    products = [
        make_product("p-b", "2026-06-01T10:30:00.000Z"),
        make_product("p-a", "2026-06-01T10:30:00.000Z"),
    ]
    rows = _rows(_connector(FakeTransport(products=products)), "products")
    assert [row["id"] for row in rows] == ["p-a", "p-b"]


def test_event_date_derived_from_created_at() -> None:
    connector = _connector(FakeTransport(BOUNDARY_PRODUCTS, BOUNDARY_ORDERS, BOUNDARY_CUSTOMERS))
    for stream in ("products", "orders", "customers"):
        rows = _rows(connector, stream)
        assert rows
        for row in rows:
            assert row["event_date"] == row["created_at"].date()


def test_batches_cap_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.commercetools.connector._BATCH_ROWS", 2)
    products = [
        make_product(f"p-{i}", (WINDOW.start + timedelta(minutes=i)).isoformat()) for i in range(5)
    ]
    batches = list(_connector(FakeTransport(products=products)).extract("products", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    for batch in batches:
        assert batch.schema.equals(PRODUCTS_SPEC.schema, check_metadata=False)


# --- offset-ceiling recovery by time splitting (3.1) ------------------------


def test_offset_ceiling_splits_window_emitting_each_record_once() -> None:
    start = WINDOW.start
    products = [
        make_product(f"p-{i:05d}", (start + timedelta(milliseconds=100 * i)).isoformat())
        for i in range(11_000)
    ]  # 11,000 > 10,000: linear offset paging alone cannot reach the last records
    transport = FakeTransport(products=products)
    rows = _rows(_connector(transport), "products")
    assert [row["id"] for row in rows] == [f"p-{i:05d}" for i in range(11_000)]
    bounds = {
        urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["where"][0]
        for url, _headers in transport.data_calls
    }
    assert len(bounds) > 1  # the window was split into sub-windows


def test_offset_ceiling_at_max_split_depth_raises_naming_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A page that is always full makes every sub-window overflow the ceiling;
    # the patched ceiling keeps the depth-32 recursion quick to reach.
    monkeypatch.setattr("balt.connectors.commercetools.connector._OFFSET_MAX", 1_000)
    transport = FakeTransport(
        products=[make_product("p-1", "2025-06-01T00:00:00.000Z")], always_full_page=True
    )
    window = ExtractWindow(
        start=datetime(2025, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 1, tzinfo=UTC)
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(CommercetoolsAPIError) as excinfo:
        emitted.extend(_connector(transport).extract("products", window))
    message = str(excinfo.value)
    assert "split depth 32" in message
    assert "extract a smaller ExtractWindow" in message
    assert emitted == []  # raises rather than truncating


# --- projection and batching (3.2) ------------------------------------------


def test_5_extra_source_field_leaves_stream_unchanged() -> None:
    """Case 5a — a source field added after the spec leaves the stream unchanged."""
    product = make_product("p-1", "2026-06-01T10:30:00.000Z", freshly_added_field="ignored")
    batches = list(_connector(FakeTransport(products=[product])).extract("products", WINDOW))
    assert len(batches) == 1
    assert batches[0].schema.equals(PRODUCTS_SPEC.schema, check_metadata=False)
    assert "freshly_added_field" not in batches[0].schema.names
    row = batches[0].to_pylist()[0]
    assert "freshly_added_field" not in row
    assert "categoryRef" not in row  # undeclared source field dropped
    assert "inventory" not in row
    assert row["name"] == '{"en":"Product p-1"}'


def test_5_missing_declared_column_raises_zero_batches() -> None:
    """Case 5b — a declared column missing from every record raises, never NULL-fills."""
    customers = [make_customer("c-1", "2026-06-01T10:30:00.000Z")]
    del customers[0]["email"]
    connector = _connector(FakeTransport(customers=customers))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'customers': declared column 'email'"):
        emitted.extend(connector.extract("customers", WINDOW))  # raises eagerly
    assert emitted == []


def test_5_missing_nested_declared_column_raises_zero_batches() -> None:
    """The drift check walks nested JSON paths (``productType.id``)."""
    products = [
        make_product("p-1", "2026-06-01T10:30:00.000Z", productType={"id": "pt-1"}),
        make_product("p-2", "2026-06-01T10:31:00.000Z"),
    ]
    for product in products:
        del product["productType"]
    connector = _connector(FakeTransport(products=products))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="stream 'products': declared column 'product_type_id'"):
        emitted.extend(connector.extract("products", WINDOW))
    assert emitted == []


def test_record_level_sparsity_emits_null() -> None:
    """A column absent from some (but not all) records of a page is not drift."""
    complete = make_product("p-full", "2026-06-01T10:30:00.000Z")
    sparse = make_product(
        "p-sparse",
        "2026-06-01T10:31:00.000Z",
        masterData={
            "published": False,
            "hasStagedChanges": True,
            "current": {"slug": {"en": "sparse-product"}},
        },
    )
    rows = _rows(_connector(FakeTransport(products=[complete, sparse])), "products")
    assert [row["id"] for row in rows] == ["p-full", "p-sparse"]
    assert rows[0]["name"] == '{"en":"Product p-full"}'
    assert rows[1]["name"] is None  # JSON-absent ≡ SQL NULL


def test_unparseable_timestamp_names_stream_and_column() -> None:
    products = [make_product("p-1", "not-a-timestamp")]
    connector = _connector(FakeTransport(products=products))
    with pytest.raises(ValueError, match="stream 'products': field 'created_at'"):
        list(connector.extract("products", WINDOW))


def test_non_string_timestamp_names_stream_and_column() -> None:
    products = [make_product("p-1", None, createdAt=1767254400)]
    connector = _connector(FakeTransport(products=products))
    with pytest.raises(ValueError, match="stream 'products': field 'created_at'"):
        list(connector.extract("products", WINDOW))


# --- failure translation (2.2, 4.1) -----------------------------------------


@pytest.mark.parametrize("code", [401, 403])
def test_auth_failure_raises_with_status_endpoint_and_scope_hint(code: int) -> None:
    transport = FakeTransport(
        products=BOUNDARY_PRODUCTS,
        data_error=_http_error(
            f"https://api.{REGION}.commercetools.com/{PROJECT_KEY}/products",
            code,
            b'{"statusCode": 401, "message": "Invalid credentials"}',
        ),
    )
    with pytest.raises(PermissionError) as excinfo:
        _connector(transport).extract("products", WINDOW)
    message = str(excinfo.value)
    assert str(code) in message
    assert transport.data_calls[0][0] in message  # endpoint
    assert f"view_products:{PROJECT_KEY}" in message  # actionable scope hint
    assert f"view_orders:{PROJECT_KEY}" in message
    assert f"view_customers:{PROJECT_KEY}" in message


def test_rate_limited_response_is_actionable_and_not_retried() -> None:
    transport = FakeTransport(
        products=BOUNDARY_PRODUCTS,
        data_error=_http_error(
            f"https://api.{REGION}.commercetools.com/{PROJECT_KEY}/products",
            429,
            b'{"statusCode": 429, "message": "Too many requests. Please try again later."}',
            headers={"Retry-After": "120"},
        ),
    )
    with pytest.raises(CommercetoolsAPIError) as excinfo:
        _connector(transport).extract("products", WINDOW)
    message = str(excinfo.value)
    assert "429" in message
    assert "Too many requests. Please try again later." in message
    assert "Retry-After: 120" in message
    assert "not retried" in message
    assert len(transport.data_calls) == 1  # no in-process retry


def test_unreachable_host_preserves_original_failure() -> None:
    transport = FakeTransport(url_error=urllib.error.URLError("name resolution failed"))
    with pytest.raises(ConnectionError, match="name resolution failed") as excinfo:
        _connector(transport).extract("products", WINDOW)
    assert isinstance(excinfo.value.__cause__, urllib.error.URLError)


def test_token_error_names_auth_endpoint_chained() -> None:
    auth_url = f"https://auth.{REGION}.commercetools.com/oauth/token"
    transport = FakeTransport(
        token_error=_http_error(
            auth_url, 400, b'{"statusCode": 400, "message": "invalid_client"}'
        )
    )
    with pytest.raises(CommercetoolsAPIError) as excinfo:
        _connector(transport).extract("products", WINDOW)
    message = str(excinfo.value)
    assert auth_url in message
    assert "400" in message
    assert "invalid_client" in message
    assert isinstance(excinfo.value.__cause__, urllib.error.HTTPError)
    assert transport.data_calls == []  # no data request after a failed token fetch


def test_token_response_without_access_token_raises() -> None:
    transport = FakeTransport(token_body=b'{"expires_in": 172800}')
    with pytest.raises(ValueError, match="oauth/token"):
        _connector(transport).extract("products", WINDOW)


def test_malformed_json_raises_value_error() -> None:
    transport = FakeTransport(raw_body=b"<html>not json</html>")
    with pytest.raises(ValueError, match="not valid JSON"):
        _connector(transport).extract("products", WINDOW)


def test_body_without_results_list_raises_naming_endpoint() -> None:
    transport = FakeTransport(raw_body=b'{"error": "ok"}')
    with pytest.raises(ValueError, match="has no 'results' list") as excinfo:
        _connector(transport).extract("products", WINDOW)
    assert transport.data_calls[0][0] in str(excinfo.value)  # endpoint named


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ----


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema, for all three streams."""
    connector = _connector(FakeTransport(BOUNDARY_PRODUCTS, BOUNDARY_ORDERS, BOUNDARY_CUSTOMERS))
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == POPULATED_COUNTS


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector(FakeTransport())  # the fake serves an empty results list
    assert list(connector.extract("products", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"products": 0, "orders": 0, "customers": 0}
    reader = as_batch_reader(PRODUCTS_SPEC, connector.extract("products", WINDOW))
    assert reader.schema.equals(PRODUCTS_SPEC.schema, check_metadata=False)
    assert reader.read_all().num_rows == 0
    reader.close()


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector(FakeTransport(BOUNDARY_PRODUCTS, BOUNDARY_ORDERS, BOUNDARY_CUSTOMERS))
    first = {stream: list(connector.extract(stream, WINDOW)) for stream in ("products", "orders", "customers")}
    second = {stream: list(connector.extract(stream, WINDOW)) for stream in ("products", "orders", "customers")}
    for stream in ("products", "orders", "customers"):
        assert first[stream] and second[stream]
        assert pa.Table.from_batches(first[stream]).equals(pa.Table.from_batches(second[stream]))


@pytest.mark.parametrize(
    "scenario", ["missing_config", "unauthorized", "rate_limited", "malformed_body"]
)
def test_4_error_handling_emits_zero_batches(scenario: str) -> None:
    """Case 4 — config, HTTP, and payload failures raise before any batch."""
    emitted: list[pa.RecordBatch] = []
    if scenario == "missing_config":
        connector = CommercetoolsConnector(transport=FakeTransport())
        expected: type[BaseException] = ValueError
        match = "BALT_COMMERCETOOLS_PROJECT_KEY"
    elif scenario == "unauthorized":
        connector = _connector(
            FakeTransport(
                products=BOUNDARY_PRODUCTS,
                data_error=_http_error(
                    f"https://api.{REGION}.commercetools.com/{PROJECT_KEY}/products",
                    401,
                    b'{"statusCode": 401, "message": "Invalid credentials"}',
                ),
            )
        )
        expected = PermissionError
        match = "status 401"
    elif scenario == "rate_limited":
        connector = _connector(
            FakeTransport(
                products=BOUNDARY_PRODUCTS,
                data_error=_http_error(
                    f"https://api.{REGION}.commercetools.com/{PROJECT_KEY}/products",
                    429,
                    b'{"statusCode": 429, "message": "Too many requests. Please try again later."}',
                    headers={"Retry-After": "120"},
                ),
            )
        )
        expected = CommercetoolsAPIError
        match = "not retried"
    else:
        connector = _connector(FakeTransport(raw_body=b"<html>not json</html>"))
        expected = ValueError
        match = "not valid JSON"
    with pytest.raises(expected, match=match):
        emitted.extend(connector.extract("products", WINDOW))
    assert emitted == []
