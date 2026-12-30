# Shopify connector

Extracts the fixed-schema, window-bounded `orders`, `products`, and
`customers` streams from the Shopify Admin GraphQL API into Arrow record
batches, so balt pipelines can load commerce data into Iceberg, Delta, or
flat files.

## Install

No extra dependency: the HTTP transport is the Python standard library
(`urllib`), so this connector ships with the core package —

```bash
pip install balt-etl
```

## Endpoint and window mapping

All three streams read the same pinned GraphQL endpoint:

```
POST https://<shop>/admin/api/2026-10/graphql.json
body: {"query": <static query document>, "variables": {"query": …, "first": 250, "after": …}}
```

Bounds come solely from the `ExtractWindow` and are sent as a quoted
server-side pre-filter with whitespace implying `AND`:

```
updated_at:>='<window start ISO-8601 UTC>' updated_at:<'<window end ISO-8601 UTC>'
```

paired with `sortKey: UPDATED_AT, reverse: false` (the sort key matching the
search field, per Shopify's guidance). The pre-filter only narrows traffic —
Shopify may silently ignore an unrecognized search field — so every returned
node is re-checked client-side against the exact half-open `[start, end)`
interval on its `updated_at`; the client-side check is authoritative. A null
`updated_at` excludes the record (SQL NULL semantics). Bounds are never
derived from the wall clock.

Pages are followed via `pageInfo.endCursor`/`hasNextPage` at the connection's
maximum page size (`first: 250`) until exhausted. Nodes re-delivered by a
mid-scan cursor shift are deduplicated by `id`; the whole window is
materialized before the first batch, sorted by `(updated_at, id)`, and
emitted in 10,000-row batches — so re-extraction of an unchanged store
produces identical batches.

**Pagination-cap split:** Shopify caps connection pagination at 25,000
objects. When the fetch loop reaches that cap with pages remaining, the
window is split at its midpoint and each half is re-queried from the first
cursor with bounded recursion (max depth 32), so every matching record is
still emitted exactly once — never silently truncated. Because sub-windows
are half-open and the client-side filter is exact, each record lands in
exactly one half.

## API reference

- [GraphQL Admin API](https://shopify.dev/docs/api/admin-graphql/latest)
- [API versioning (current stable `2026-10`)](https://shopify.dev/docs/api/usage/versioning)
- [Pagination](https://shopify.dev/docs/api/usage/pagination-graphql)
- [Search query syntax](https://shopify.dev/docs/api/usage/search-syntax)
- [Rate limits (`THROTTLED` inside HTTP 200)](https://shopify.dev/docs/apps/build/apis/graphql-admin/rate-limits)

## Authentication

`X-Shopify-Access-Token: <access-token>` on every request — the Admin API
access token of a custom app in the store (revealed once, does not expire).
Credentials are never hardcoded: they come from constructor arguments or the
environment. HTTP 401/403 raises an actionable error naming the endpoint and
status.

**Required scopes** (README-level configuration the connector cannot verify
at runtime):

- `read_products` — the `products` stream.
- `read_customers` — the `customers` stream.
- `read_orders` — orders **created within the last 60 days**; declare
  `read_all_orders` alongside it to extract older orders (an under-scoped
  token silently narrows history — old orders simply don't match, which
  looks like an empty window).
- Protected-customer-data access (name/email/phone on orders and customers)
  — request both levels in the Dev Dashboard; until granted, those fields
  return null with an approval error.

## Environment variables

Loaded through `ShopifySettings` (a `pydantic-settings` `BaseSettings`
class whose field descriptions name each variable); an explicit constructor
argument always wins over the environment, and missing configuration raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SHOPIFY_SHOP` | Store domain, e.g. `acme.myshopify.com` (a scheme prefix or trailing slash is stripped) | Yes, unless `shop=` is passed | `ShopifyConnector(shop=...)` |
| `BALT_SHOPIFY_ACCESS_TOKEN` | Custom-app Admin API access token sent as `X-Shopify-Access-Token` | Yes, unless `access_token=` is passed | `ShopifyConnector(access_token=...)` |

## Streams

All three streams are windowed half-open on `updated_at`, declare fixed
schemas (see `schemas.py`; every timestamp is `timestamp[us, tz="UTC"]`,
money values stay strings, tag lists are `list<string>`), and are projected
onto exactly the declared columns — undeclared source fields are dropped. A
declared column absent from every node of a fetched page raises naming the
stream and column before any batch. Loads use the default
`overwrite_partition` write mode keyed on `event_date` (the UTC date of
`updated_at`), so callers pass `ExtractWindow(partition_column="event_date")`
and window re-extraction overwrites exactly the touched partitions.

### `orders`

| Column | Source |
| --- | --- |
| `id` | `id` |
| `name` | `name` |
| `number` | `number` |
| `email` | `email` (protected customer data) |
| `customer_id` | `customer.id` (flattened) |
| `created_at` / `updated_at` / `processed_at` / `cancelled_at` / `closed_at` | `createdAt` / `updatedAt` / `processedAt` / `cancelledAt` / `closedAt` |
| `currency_code` | `currencyCode` |
| `financial_status` | `displayFinancialStatus` |
| `fulfillment_status` | `displayFulfillmentStatus` |
| `test` | `test` |
| `tags` | `tags` |
| `total_price` | `totalPriceSet.shopMoney.amount` (string, never float) |
| `event_date` | derived: UTC date of `updated_at` |

### `products`

| Column | Source |
| --- | --- |
| `id` | `id` |
| `title` | `title` |
| `handle` | `handle` |
| `status` | `status` |
| `vendor` | `vendor` |
| `product_type` | `productType` |
| `tags` | `tags` |
| `published_at` | `publishedAt` |
| `created_at` / `updated_at` | `createdAt` / `updatedAt` |
| `event_date` | derived: UTC date of `updated_at` |

### `customers`

| Column | Source |
| --- | --- |
| `id` | `id` |
| `first_name` / `last_name` | `firstName` / `lastName` (protected) |
| `phone` | `phone` (protected) |
| `email` | `defaultEmailAddress.emailAddress` (flattened; the flat `email` field is deprecated) |
| `number_of_orders` | `numberOfOrders` (string) |
| `amount_spent` | `amountSpent.amount` (string, never float) |
| `state` | `state` |
| `tags` | `tags` |
| `created_at` / `updated_at` | `createdAt` / `updatedAt` |
| `event_date` | derived: UTC date of `updated_at` |

## API version pin

The endpoint pins `2026-10` (released October 2026, supported until
October 2027). Shopify "falls forward" unversioned requests, so the pin is
deliberate: bumping `_API_VERSION` in `connector.py` is an explicit upgrade
(performed with the version's changelog in hand), not a side effect.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.shopify import ShopifyConnector

connector = ShopifyConnector()  # reads BALT_SHOPIFY_* from the environment
batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations for the three streams
- `connector.py` — implementation (config resolution, transport seam,
  pre-filter and cursor loop with cap splitting, projection, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_shopify_connector.py`.
