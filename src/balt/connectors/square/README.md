# Square connector

Extracts the fixed-schema, window-bounded `payments`, `orders`, `customers`,
and `catalog` streams from the [Square Connect API](https://developer.squareup.com/docs)
into Arrow record batches, so balt pipelines can load a seller's commerce data
into Iceberg, Delta, or flat files.

## Install

No extra required — the HTTP transport is standard library only, so the plain
core install is enough:

```bash
pip install balt-etl
```

## Authentication and configuration

Every request carries `Authorization: Bearer <access token>` plus a pinned
`Square-Version` header. Two token styles work through the same header:

- **Personal access token** (Developer Console → Credentials → "production
  access token"): the documented credential for server-to-server extraction of
  your **own** account — the usual balt case. No exchange, no refresh, no
  expiry comparison against the clock.
- **OAuth 2.0 access token**: required only for apps serving *other* sellers;
  mint it out of band and hand it to the connector — balt never runs the
  authorization-code/PKCE browser flow.

HTTP uses the standard library behind an injectable `transport=` seam — no
extra dependency, and tests substitute a fake transport instead of the network.

### Environment variables

Loading goes through `SquareSettings` (a `pydantic-settings` `BaseSettings`
class whose field descriptions name each variable); an explicit constructor
argument always wins over the environment, and missing configuration raises an
error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SQUARE_ACCESS_TOKEN` | Access token sent as `Authorization: Bearer <token>` | Yes, unless `access_token=` is passed | `SquareConnector(access_token=...)` |
| `BALT_SQUARE_BASE_URL` | API base URL; defaults to production `https://connect.squareup.com` | No | `SquareConnector(base_url=...)` |
| `BALT_SQUARE_LOCATION_IDS` | Comma-separated location IDs overriding discovery | No — locations are discovered from `GET /v2/locations` | `SquareConnector(location_ids=...)` |
| `BALT_SQUARE_API_VERSION` | `Square-Version` request header; defaults to `2026-12-16` | No | `SquareConnector(api_version=...)` |

Environments (match the token to the base URL):

| Environment | Base URL |
| --- | --- |
| Production | `https://connect.squareup.com` (default) |
| Sandbox | `https://connect.squareupsandbox.com` |

The base URL is normalized: an absolute `http(s)` scheme is required, and a
trailing slash or `/v2` suffix is stripped, so request URLs are always
`<base>/v2/<path>`.

## Window mapping

All four streams are windowed half-open `[start, end)` on the immutable
`created_at` field, with bounds derived **solely** from the `ExtractWindow`
(never the wall clock). Each endpoint's server-side time filter only narrows
traffic — every returned record is re-checked against `start <= created_at <
end` client-side, and records with a null `created_at` are excluded.

| Stream | Endpoint | Server-side pre-filter | Client-side check |
| --- | --- | --- | --- |
| `payments` | `GET /v2/payments` | `begin_time`/`end_time` + `sort_field=CREATED_AT`, `sort_order=ASC`, `limit=100` | exact `[start, end)` on `created_at` |
| `orders` | `POST /v2/orders/search` | `query.filter.date_time_filter.created_at` + paired `CREATED_AT`/`ASC` sort, `limit=1000` | exact `[start, end)` on `created_at` |
| `customers` | `POST /v2/customers/search` | `query.filter.created_at` (`start_at`/`end_at`), `limit=100` | exact `[start, end)` on `created_at` |
| `catalog` | `POST /v2/catalog/search` | exclusive `begin_time` = window start minus 1 ms (a provable superset of the `created_at` window; there is no `created_at` filter on the Catalog API), `limit=1000` | exact `[start, end)` on `created_at` |

Pagination is cursor-driven and forward-only: each request repeats the
original filters with only the response's `cursor` added, stopping when a
response carries no cursor. The whole window is materialized, sorted by
`(created_at, id)`, and emitted as deterministic 10,000-row batches, so
reruns of an unchanged account are byte-identical. Failures raise actionable
errors (401/403 with the API `category`/`code`, 429 with
`RATE_LIMIT_ERROR`/`RATE_LIMITED`) with **no in-process retry** — the
orchestrator re-runs the same window.

### Location scoping

`GET /v2/payments` silently defaults to the seller's main location, so the
connector resolves the location list once per extract — from
`BALT_SQUARE_LOCATION_IDS` when configured, otherwise from `GET /v2/locations`
— then:

- walks `payments` **once per location**;
- searches `orders` in **chunks of at most 10 location IDs** per request
  (SearchOrders' documented cap);
- `customers` and `catalog` are account-wide and take no location parameter.

## Streams

Fixed schemas (see `schemas.py`); all timestamps are `timestamp[us, tz="UTC"]`
and every stream carries the derived `event_date` partition column.

### `payments`

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `app_id` | `app_id` | string |
| `location_id` | `location_id` | string |
| `status` | `status` | string |
| `amount` | `amount_money.amount` (flattened) | int64 |
| `currency` | `amount_money.currency` (flattened) | string |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `orders`

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `location_id` | `location_id` | string |
| `state` | `state` | string |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `customers`

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `catalog`

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `type` | `type` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `created_at` | date32 |

Responses are projected to exactly these fields — undeclared source fields
are dropped, and a declared column absent from every record of a fetched page
raises before any batch is emitted (never NULL-filled across a page). Loads
use the default `overwrite_partition` write mode keyed on `event_date`.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.square import SquareConnector

# Reads BALT_SQUARE_* from the environment; constructor arguments win.
connector = SquareConnector()
batches = connector.extract(
    "payments",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations for the four
  streams
- `connector.py` — implementation (settings resolution, base-URL
  normalization, transport seam, per-stream request construction, cursor
  walks, projection, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_square_connector.py`, with the contract-gate
fixture in `tests/contract_cases/square.py`.
