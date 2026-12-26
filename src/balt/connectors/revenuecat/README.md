# RevenueCat connector

Extracts fixed-schema, window-bounded subscriber and purchase-transaction
streams from RevenueCat into Arrow record batches, so balt pipelines can
land customer and revenue truth from the app store in Iceberg, Delta, or
flat files.

## Endpoints and window mapping

The connector reads two RevenueCat REST API v2 endpoints:

- `GET /v2/projects/{project_id}/customers` — the cursor-paged customer
  list (`limit=100`, `next_page` cursors followed verbatim). Drives the
  `subscribers` stream, windowed on the customer's `first_seen_at`.
- `GET /v2/projects/{project_id}/customers/{customer_id}/purchases` — one
  request per customer (also `limit=100`, cursor-paged). Drives the
  `transactions` stream, windowed on the purchase's `purchased_at`.

**No list endpoint accepts a date filter** (verified against RevenueCat's
published OpenAPI spec — only `audit_logs` has date parameters), and there
is **no project-wide purchases list** (`/projects/{id}/purchases` is a
search endpoint requiring a store identifier). The window therefore never
becomes a query parameter: the connector performs the full cursor walk and
applies the exact half-open client-side filter `start <= t < end`, with
bounds taken only from the `ExtractWindow` — never the wall clock. A row at
exactly `start` is kept, a row at exactly `end` is dropped.

- `subscribers` means "customers **created** within the window"
  (`first_seen_at` never mutates, so reruns are stable; `last_seen_at`
  would not be — it moves on every SDK session).
- `transactions` means "purchases **made** within the window"
  (`purchased_at`).

The `transactions` fan-out costs one purchases request **per customer in
the project**, independent of window size — that is the API's shape, not
an implementation shortcut. Page size is bounded at 100 and the Customer
Information rate limit (below) bounds throughput; the orchestrator's window
slicing bounds the output. For very large projects, RevenueCat's
**Scheduled Data Exports** (dashboard-configured bucket push) is the
volume-appropriate path — it is a different delivery model this pull
connector does not automate.

Requests are buffered until the whole walk succeeds, sorted by the window
timestamp then id (NULLs first), and emitted in 10,000-row batches: a
failure on any later page raises with **zero batches**, and an unchanged
window always re-extracts to the identical batch sequence.

## API reference

- [RevenueCat API v2 reference](https://www.revenuecat.com/docs/api-v2)
- [RevenueCat authentication — secret API
  keys](https://www.revenuecat.com/docs/projects/authentication)

## Authentication and configuration

Requests authenticate with `Authorization: Bearer <secret key>` — an
`sk_`-prefixed secret key created in the RevenueCat dashboard (Project
setup → API keys). The customers list needs the
`customer_information:customers:read` permission and the purchases fan-out
`customer_information:purchases:read`; the key is never logged or embedded
in error messages (any echoed URL or body is scrubbed).

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead
of the network.

## Environment variables

Environment loading goes through `RevenueCatSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`RevenueCatSettings()` reads them directly. An explicit constructor
argument always wins over the environment, and a missing value raises an
error naming the variable.

| Variable                   | Purpose                                       | Required                            | Constructor override |
| -------------------------- | --------------------------------------------- | ----------------------------------- | -------------------- |
| `BALT_REVENUECAT_API_KEY`  | Secret API key (`sk_...`) sent as Bearer auth | Yes, unless `api_key=` is passed    | `api_key`            |
| `BALT_REVENUECAT_PROJECT_ID` | RevenueCat project id used in the `/v2/projects/{project_id}` paths | Yes, unless `project_id=` is passed | `project_id`       |

## Rate limits

Every RevenueCat response declares its rate-limit domain; the endpoints
this connector reads belong to the **Customer Information domain: 480
requests per minute** per project. A `429` raises before any batch,
naming the domain limit and preserving the original response (`Retry-After`
and the machine-readable `retryable`/`backoff_ms` body). The connector
does not sleep or retry — loads are idempotent under
`overwrite_partition`, so the orchestrator's retry is the backoff policy.

## Streams

### `subscribers`

Full cursor walk of the customers list, windowed on `first_seen_at`
(epoch milliseconds → tz-aware UTC). Responses are projected to exactly
these fields; undeclared response fields — nested `active_entitlements`,
`attributes`, `experiment` objects and `object`/`project_id` markers —
are dropped. A declared field missing from a response item raises before
any batch (never NULL-filled); a declared nullable field present as JSON
`null` emits NULL.

| Column                     | Type                          | API source field        |
| -------------------------- | ----------------------------- | ----------------------- |
| `id`                       | `string` (non-null)           | `id`                    |
| `first_seen_at`            | `timestamp[us, tz=UTC]` (non-null) | `first_seen_at` (window column, epoch ms) |
| `last_seen_at`             | `timestamp[us, tz=UTC]` (nullable) | `last_seen_at` (epoch ms) |
| `last_seen_app_version`    | `string` (nullable)           | `last_seen_app_version` |
| `last_seen_country`        | `string` (nullable)           | `last_seen_country`     |
| `last_seen_platform`       | `string` (nullable)           | `last_seen_platform`    |
| `last_seen_platform_version` | `string` (nullable)         | `last_seen_platform_version` |
| `event_date`               | `date32`                      | derived: UTC date of `first_seen_at` |

### `transactions`

Customers walk followed by one purchases request per walked customer
(both walks cursor-followed), windowed on `purchased_at`. The nested
`revenue_in_usd {currency, gross, commission, tax, proceeds}` object is
flattened to the declared `revenue_*` columns; nested `entitlements` and
`redemption` objects are dropped.

| Column                      | Type                          | API source field                     |
| --------------------------- | ----------------------------- | ------------------------------------ |
| `id`                        | `string` (non-null)           | `id`                                 |
| `customer_id`               | `string` (non-null)           | `customer_id`                        |
| `original_customer_id`      | `string` (non-null)           | `original_customer_id`               |
| `product_id`                | `string` (non-null)           | `product_id`                         |
| `purchased_at`              | `timestamp[us, tz=UTC]` (non-null) | `purchased_at` (window column, epoch ms) |
| `quantity`                  | `int64` (nullable)            | `quantity`                           |
| `status`                    | `string` (nullable)           | `status` (`owned` / `refunded`)      |
| `store`                     | `string` (nullable)           | `store`                              |
| `environment`               | `string` (nullable)           | `environment`                        |
| `store_purchase_identifier` | `string` (nullable)           | `store_purchase_identifier`          |
| `ownership`                 | `string` (nullable)           | `ownership`                          |
| `country`                   | `string` (nullable)           | `country`                            |
| `revenue_currency`          | `string` (nullable)           | `revenue_in_usd.currency`            |
| `revenue_gross`             | `float64` (nullable)          | `revenue_in_usd.gross`               |
| `revenue_commission`        | `float64` (nullable)          | `revenue_in_usd.commission`          |
| `revenue_tax`               | `float64` (nullable)          | `revenue_in_usd.tax`                 |
| `revenue_proceeds`          | `float64` (nullable)          | `revenue_in_usd.proceeds`            |
| `event_date`                | `date32`                      | derived: UTC date of `purchased_at`  |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and re-extracting a window
overwrites exactly the touched partitions.

Failures raise before any batch: `401`/`403` name the rejected key or the
missing `customer_information:*:read` permission, `404` names the
configured project id, `429` surfaces the 480 requests/minute domain limit
with the original response preserved, and malformed JSON describes the
parse failure.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.revenuecat import RevenueCatConnector

connector = RevenueCatConnector()  # or api_key=..., project_id=...
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)
for batch in connector.extract("subscribers", window):
    ...  # pa.RecordBatch matching the declared spec.schema
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport, cursor
  walking, fan-out, window filter, projection, ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_revenuecat_connector.py`.
