"""Shopify source connector: window-bounded streams over the Admin GraphQL API.

Endpoint: ``POST https://<shop>/admin/api/2026-10/graphql.json`` — one pinned
stable API version (bumping it is a deliberate change, see README), three
static GraphQL query documents (one per stream), and forward cursor
pagination on ``pageInfo.endCursor``/``hasNextPage`` at the connection's
maximum page size (``first: 250``).

Each request carries a quoted ``updated_at:>='…' updated_at:<'…'`` search
pre-filter with ``sortKey: UPDATED_AT`` ascending, but the pre-filter only
narrows traffic: every node is re-checked against the exact half-open
``[start, end)`` window client-side, because Shopify silently ignores invalid
search fields and never contractualizes boundary inclusiveness. The whole
window is materialized (deduplicated by ``id``, sorted by
``(updated_at, id)``) before the first batch, so a failed page emits zero
batches and reruns over an unchanged store are byte-identical.

Authentication: ``X-Shopify-Access-Token: <token>`` on every request. Shop
domain and token come from constructor arguments falling back to
``BALT_SHOPIFY_SHOP``/``BALT_SHOPIFY_ACCESS_TOKEN``; nothing is hardcoded.

HTTP uses only the standard library (core stays pyarrow + pydantic-settings)
behind an injectable ``transport=`` seam. Shopify caps connection pagination
at 25,000 objects: when that cap is hit with pages remaining, the window is
split at its midpoint and each half re-queried from the first cursor
(bounded recursion) so every record is still emitted exactly once — never
silently truncated. Throttling arrives inside HTTP 200 bodies as GraphQL
``errors`` (``THROTTLED``/``MAX_COST_EXCEEDED``); the connector raises with
the API's details and never retries in-process — the orchestrator re-runs
the same idempotent window.
"""

import json
import logging
import re
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.shopify.schemas import CUSTOMERS_SPEC, ORDERS_SPEC, PRODUCTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "ShopifyAPIError",
    "ShopifyConnector",
    "ShopifySettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_SHOPIFY_"
_SHOP_ENV = _ENV_PREFIX + "SHOP"
_TOKEN_ENV = _ENV_PREFIX + "ACCESS_TOKEN"
_API_VERSION = "2026-10"
_ENDPOINT = "https://{shop}/admin/api/" + _API_VERSION + "/graphql.json"
_PAGE_SIZE = 250  # the connections' maximum page size
_MAX_PAGE_NODES = 25_000  # Shopify caps connection pagination at 25k objects
_MAX_SPLIT_DEPTH = 32
_BATCH_ROWS = 10_000

_QUERIES: dict[str, str] = {
    "orders": """
        query Window($query: String, $first: Int!, $after: String) {
          orders(
            query: $query
            first: $first
            after: $after
            sortKey: UPDATED_AT
            reverse: false
          ) {
            nodes {
              id
              name
              number
              email
              customer { id }
              createdAt
              updatedAt
              processedAt
              cancelledAt
              closedAt
              currencyCode
              displayFinancialStatus
              displayFulfillmentStatus
              test
              tags
              totalPriceSet { shopMoney { amount currencyCode } }
            }
            pageInfo { hasNextPage endCursor }
          }
        }
    """,
    "products": """
        query Window($query: String, $first: Int!, $after: String) {
          products(
            query: $query
            first: $first
            after: $after
            sortKey: UPDATED_AT
            reverse: false
          ) {
            nodes {
              id
              title
              handle
              status
              vendor
              productType
              tags
              publishedAt
              createdAt
              updatedAt
            }
            pageInfo { hasNextPage endCursor }
          }
        }
    """,
    "customers": """
        query Window($query: String, $first: Int!, $after: String) {
          customers(
            query: $query
            first: $first
            after: $after
            sortKey: UPDATED_AT
            reverse: false
          ) {
            nodes {
              id
              firstName
              lastName
              phone
              defaultEmailAddress { emailAddress }
              numberOfOrders
              amountSpent { amount currencyCode }
              state
              tags
              createdAt
              updatedAt
            }
            pageInfo { hasNextPage endCursor }
          }
        }
    """,
}

#: Declared column -> source path within one GraphQL node (nested selections
#: are flattened, e.g. ``totalPriceSet.shopMoney.amount`` -> ``total_price``).
_SOURCE_PATHS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    ORDERS_SPEC.name: (
        ("id", ("id",)),
        ("name", ("name",)),
        ("number", ("number",)),
        ("email", ("email",)),
        ("customer_id", ("customer", "id")),
        ("created_at", ("createdAt",)),
        ("updated_at", ("updatedAt",)),
        ("processed_at", ("processedAt",)),
        ("cancelled_at", ("cancelledAt",)),
        ("closed_at", ("closedAt",)),
        ("currency_code", ("currencyCode",)),
        ("financial_status", ("displayFinancialStatus",)),
        ("fulfillment_status", ("displayFulfillmentStatus",)),
        ("test", ("test",)),
        ("tags", ("tags",)),
        ("total_price", ("totalPriceSet", "shopMoney", "amount")),
    ),
    PRODUCTS_SPEC.name: (
        ("id", ("id",)),
        ("title", ("title",)),
        ("handle", ("handle",)),
        ("status", ("status",)),
        ("vendor", ("vendor",)),
        ("product_type", ("productType",)),
        ("tags", ("tags",)),
        ("published_at", ("publishedAt",)),
        ("created_at", ("createdAt",)),
        ("updated_at", ("updatedAt",)),
    ),
    CUSTOMERS_SPEC.name: (
        ("id", ("id",)),
        ("first_name", ("firstName",)),
        ("last_name", ("lastName",)),
        ("phone", ("phone",)),
        ("email", ("defaultEmailAddress", "emailAddress")),
        ("number_of_orders", ("numberOfOrders",)),
        ("amount_spent", ("amountSpent", "amount")),
        ("state", ("state",)),
        ("tags", ("tags",)),
        ("created_at", ("createdAt",)),
        ("updated_at", ("updatedAt",)),
    ),
}
_TIMESTAMP_COLUMNS = frozenset(
    {"created_at", "updated_at", "processed_at", "cancelled_at", "closed_at", "published_at"}
)
_INT_COLUMNS = frozenset({"number"})
_BOOL_COLUMNS = frozenset({"test"})
_LIST_COLUMNS = frozenset({"tags"})
#: ``numberOfOrders`` is an ``UnsignedInt64`` scalar that may serialize as a
#: JSON number or string; keep it a lossless string either way.
_STRINGIFY_COLUMNS = frozenset({"number_of_orders"})

_ENV_VARS = {"shop": _SHOP_ENV, "access_token": _TOKEN_ENV}

_SEARCH_RANGE = re.compile(r"updated_at:>='([^']+)' updated_at:<'([^']+)'")


class ShopifySettings(BaseSettings):
    """Environment-backed configuration for the Shopify connector.

    Loads directly from the ``BALT_SHOPIFY_*`` environment variables; each
    field description names its exact variable so IDEs surface the settings.
    The connector lets explicit constructor arguments win over these values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    shop: str = Field(
        description=(
            "Store domain (e.g. acme.myshopify.com) used as "
            f"https://<shop>/admin/api/{_API_VERSION}/graphql.json; loaded from "
            f"the {_SHOP_ENV} environment variable."
        )
    )
    access_token: str = Field(
        description=(
            "Custom-app Admin API access token sent as `X-Shopify-Access-Token`; "
            f"loaded from the {_TOKEN_ENV} environment variable."
        )
    )


class ShopifyAPIError(Exception):
    """A failed Shopify response (HTTP status or GraphQL ``errors`` array)."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: Seam for HTTP: ``(url, headers, body) -> response`` where ``body`` is the
#: JSON document of a POST. The default stdlib implementation returns HTTP
#: errors as responses (the connector translates status codes itself) and
#: raises ``urllib.error.URLError`` for connection-level failures.
Transport = Callable[[str, Mapping[str, str], bytes | None], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {
    spec.name: spec for spec in (ORDERS_SPEC, PRODUCTS_SPEC, CUSTOMERS_SPEC)
}


class ShopifyConnector:
    """Extract the fixed-schema ``orders``/``products``/``customers`` streams.

    Configuration resolves constructor-first (``shop``, ``access_token``) with
    a fallback to the ``BALT_SHOPIFY_*`` environment variables; missing values
    raise naming the variable. ``transport=`` swaps the default stdlib HTTP
    implementation for a canned-response fake in tests.
    """

    name = "shopify"

    def __init__(
        self,
        shop: str | None = None,
        access_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._shop = shop
        self._access_token = access_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (ORDERS_SPEC, PRODUCTS_SPEC, CUSTOMERS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        shop, token = self._config()
        endpoint = _ENDPOINT.format(shop=shop)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Shopify-Access-Token": token,
        }
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, endpoint, headers, start, end, depth=0)
        rows.sort(key=lambda row: (row["updated_at"], row["id"]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (("shop", self._shop), ("access_token", self._access_token))
            if value is not None
        }
        try:
            settings = ShopifySettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if not settings.shop:
            raise ValueError(
                f"no Shopify store domain: pass shop=... to the constructor or set {_SHOP_ENV}"
            )
        if not settings.access_token:
            raise ValueError(
                f"no Shopify access token: pass access_token=... to the constructor "
                f"or set {_TOKEN_ENV}"
            )
        return _normalize_shop(settings.shop, _SHOP_ENV), settings.access_token

    def _fetch_window(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Page through one time range, splitting it if the pagination cap is hit."""
        rows_by_id: dict[str, dict[str, Any]] = {}
        search = _search_query(start, end)
        cursor: str | None = None
        fetched = 0
        while True:
            variables: dict[str, Any] = {"query": search, "first": _PAGE_SIZE}
            if cursor is not None:
                variables["after"] = cursor
            body = json.dumps({"query": _QUERIES[spec.name], "variables": variables}).encode("utf-8")
            payload = self._request(endpoint, headers, body, spec)
            connection = payload["data"].get(spec.name)
            if (
                not isinstance(connection, dict)
                or not isinstance(connection.get("nodes"), list)
                or not isinstance(connection.get("pageInfo"), dict)
            ):
                raise ValueError(
                    f"stream {spec.name!r}: Shopify response for {endpoint} lacks the "
                    f"expected {spec.name} connection with a nodes list and pageInfo"
                )
            nodes: list[dict[str, Any]] = []
            for node in connection["nodes"]:
                if not isinstance(node, dict):
                    raise ValueError(
                        f"stream {spec.name!r}: Shopify response for {endpoint} contains "
                        f"a non-object node ({type(node).__name__})"
                    )
                nodes.append(node)
            rows = _page_rows(spec, nodes, endpoint, start, end)
            for row in rows:
                rows_by_id[row["id"]] = row  # a cursor shift may re-deliver a node
            fetched += len(nodes)
            page_info = connection["pageInfo"]
            if not page_info.get("hasNextPage"):
                return list(rows_by_id.values())
            if fetched >= _MAX_PAGE_NODES:
                return self._split_window(spec, endpoint, headers, start, end, depth=depth)
            next_cursor = page_info.get("endCursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                raise ValueError(
                    f"stream {spec.name!r}: Shopify page for {endpoint} reports "
                    "hasNextPage without an endCursor"
                )
            cursor = next_cursor

    def _split_window(
        self,
        spec: StreamSpec,
        endpoint: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Recover from the 25,000-object cap: split the window, re-query each half.

        Sub-windows are half-open and client-side filtering is exact, so each
        record lands in exactly one half (rows merge globally in ``extract``).
        """
        if depth >= _MAX_SPLIT_DEPTH:
            raise ShopifyAPIError(
                f"stream {spec.name!r}: Shopify pagination cap of {_MAX_PAGE_NODES} objects "
                f"hit at split depth {depth} for window {start.isoformat()}..{end.isoformat()}; "
                "narrow the ExtractWindow so each half fits under the cap"
            )
        mid = start + (end - start) / 2
        if mid <= start or mid >= end:
            raise ShopifyAPIError(
                f"stream {spec.name!r}: Shopify pagination cap of {_MAX_PAGE_NODES} objects "
                f"hit for a window too small to split: "
                f"{start.isoformat()}..{end.isoformat()}"
            )
        left = self._fetch_window(spec, endpoint, headers, start, mid, depth=depth + 1)
        right = self._fetch_window(spec, endpoint, headers, mid, end, depth=depth + 1)
        return left + right

    def _request(
        self, url: str, headers: Mapping[str, str], body: bytes, spec: StreamSpec
    ) -> dict[str, Any]:
        """Perform one GraphQL POST and decode an HTTP-200 body free of ``errors``."""
        try:
            response = self._transport(url, headers, body)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Shopify request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            raise _status_error(response.status, url, response.body)
        try:
            payload = json.loads(response.body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"stream {spec.name!r}: Shopify returned a malformed JSON body from "
                f"{url}: {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise ValueError(
                f"stream {spec.name!r}: Shopify response for {url} is not a JSON object "
                f"(got {type(payload).__name__})"
            )
        errors = payload.get("errors")
        if isinstance(errors, list) and errors:
            raise _graphql_error(spec, url, errors)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ValueError(
                f"stream {spec.name!r}: Shopify response for {url} lacks the expected "
                "'data' object"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_SHOPIFY_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Shopify configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass shop=/access_token= to the constructor or "
    return ValueError(f"no Shopify configuration: {override}set {', '.join(variables)}")


def _normalize_shop(value: str, variable: str) -> str:
    """Bare store host: strip a scheme prefix and any trailing slash."""
    shop = value.strip()
    for scheme in ("https://", "http://"):
        if shop.startswith(scheme):
            shop = shop[len(scheme) :]
            break
    shop = shop.rstrip("/")
    if not shop or "/" in shop:
        raise ValueError(
            f"{variable} must be a bare store domain like acme.myshopify.com, got {value!r}"
        )
    return shop


def _iso(value: datetime) -> str:
    """Format an instant as ISO-8601 UTC with the documented ``Z`` suffix."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _search_query(start: datetime, end: datetime) -> str:
    """The server-side pre-filter: quoted bounds, whitespace implying AND."""
    return f"updated_at:>='{_iso(start)}' updated_at:<'{_iso(end)}'"


def _page_rows(
    spec: StreamSpec,
    nodes: list[dict[str, Any]],
    endpoint: str,
    start: datetime,
    end: datetime,
) -> list[dict[str, Any]]:
    """Check one page for declared-column presence, then project it onto declared rows."""
    paths = _SOURCE_PATHS[spec.name]
    for column, path in paths:
        if nodes and not any(_dig(node, path)[1] for node in nodes):
            raise ValueError(
                f"stream {spec.name!r}: declared column {column!r} missing from every node "
                f"of the Shopify page ({endpoint})"
            )
    rows: list[dict[str, Any]] = []
    for node in nodes:
        row: dict[str, Any] = {}
        for column, path in paths:
            value, present = _dig(node, path)
            if not present or value is None:
                row[column] = None
            elif column in _TIMESTAMP_COLUMNS:
                row[column] = _parse_timestamp(spec, column, value, endpoint)
            else:
                row[column] = _coerce(spec, column, value, endpoint)
        if row["id"] is None:
            # Deduplication and the (updated_at, id) sort key need it per node.
            raise ValueError(
                f"stream {spec.name!r}: declared column 'id' is null on a node of the "
                f"Shopify page ({endpoint})"
            )
        updated = row["updated_at"]
        if updated is None or not (start <= updated < end):
            continue  # null window time excludes the record; membership is ours, not the server's
        row["event_date"] = updated.date()  # derived UTC partition column
        rows.append(row)
    return rows


def _dig(node: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)`` — absent keys are not nulls.

    A null intermediate (e.g. ``"customer": null``) is present with a null
    value.
    """
    value: Any = node
    for key in path:
        if value is None:
            return None, True
        if not isinstance(value, Mapping) or key not in value:
            return None, False
        value = value[key]
    return value, True


def _parse_timestamp(spec: StreamSpec, column: str, value: Any, endpoint: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} is not a valid ISO-8601 "
            f"timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} has a naive timestamp {value!r}; "
            "timestamps must be UTC"
        )
    return parsed.astimezone(UTC)


def _coerce(spec: StreamSpec, column: str, value: Any, endpoint: str) -> Any:
    """Shape one non-timestamp value to its declared Arrow type (strict on drift)."""
    if column in _BOOL_COLUMNS:
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if column in _INT_COLUMNS:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected an integer, "
                f"got {type(value).__name__}"
            )
        return value
    if column in _LIST_COLUMNS:
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise ValueError(
                f"stream {spec.name!r}: field {column!r} expected a list of strings, "
                f"got {type(value).__name__}"
            )
        return list(value)
    if column in _STRINGIFY_COLUMNS:
        return str(value)
    if isinstance(value, str):
        return value
    raise ValueError(
        f"stream {spec.name!r}: field {column!r} expected a string, got {type(value).__name__}"
    )


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _snippet(body: str) -> str:
    """A single-line body excerpt for error messages."""
    text = " ".join(body.split())
    return text[:200] if text else "(empty body)"


def _status_error(status: int, endpoint: str, body: str) -> Exception:
    """Translate a non-2xx response into an actionable error; never retried in-process."""
    if status in (401, 403):
        return ShopifyAPIError(
            f"Shopify authentication failed: HTTP {status} from {endpoint}; "
            f"check {_TOKEN_ENV} (a rotated token, a missing read scope, orders older "
            "than 60 days without read_all_orders, or unapproved protected-customer-data "
            f"access): {_snippet(body)}"
        )
    return ShopifyAPIError(f"Shopify request failed: HTTP {status} from {endpoint}: {_snippet(body)}")


def _graphql_error(spec: StreamSpec, endpoint: str, errors: list[Any]) -> ShopifyAPIError:
    """The GraphQL ``errors`` array as one actionable message (no in-process retry)."""
    parts: list[str] = []
    for error in errors:
        if not isinstance(error, dict):
            parts.append(str(error))
            continue
        message = error.get("message")
        extensions = error.get("extensions")
        extensions = extensions if isinstance(extensions, dict) else {}
        code = extensions.get("code")
        text = f"[{code}] {message}" if code is not None else str(message)
        cost = extensions.get("cost")
        throttle = cost.get("throttleStatus") if isinstance(cost, dict) else None
        if isinstance(throttle, dict):
            telemetry = ", ".join(
                f"{key}={throttle[key]}"
                for key in ("currentlyAvailable", "restoreRate", "maximumAvailable")
                if key in throttle
            )
            if telemetry:
                text = f"{text} ({telemetry})"
        parts.append(text)
    return ShopifyAPIError(
        f"stream {spec.name!r}: Shopify GraphQL errors from {endpoint}: {'; '.join(parts)}"
    )


def _stdlib_transport(
    url: str, headers: Mapping[str, str], body: bytes | None
) -> TransportResponse:
    """Default transport: one stdlib POST returning status, body, and headers."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )
