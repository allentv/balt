# Commercetools connector

Window-bounded extraction of fixed-schema `products`, `orders`, and
`customers` streams from the commercetools platform HTTP APIs, so commerce
data can be loaded into Iceberg, Delta, or flat files on a schedule. HTTP
uses the standard library behind an injectable `transport=` seam — no extra
dependency, so plain `pip install balt-etl` is enough (there is no
`balt-etl[commercetools]` extra and no SDK: commercetools ships no official
Python SDK).

## Endpoint and window mapping

Each stream reads one platform endpoint:

```
GET https://api.{region}.commercetools.com/{projectKey}/products
GET https://api.{region}.commercetools.com/{projectKey}/orders
GET https://api.{region}.commercetools.com/{projectKey}/customers
```

`ExtractWindow` maps to a server-side Query Predicate on the immutable
`createdAt` field:

```
where=createdAt > "<start − 1 ms>" and createdAt < "<ceil(end)>"
```

Bounds derive solely from `window.start`/`window.end` (never the wall clock),
formatted ISO-8601 UTC at millisecond precision with a `Z` suffix. The
documented strict `>`/`<` operators may over-include at most one millisecond
at each edge, so the pre-filter only narrows traffic — every record is
re-checked against the exact half-open `[start, end)` interval client-side,
and that exact check decides membership.

## API reference

- General concepts (hosts, regions, sparse JSON):
  <https://docs.commercetools.com/api/general-concepts>
- Authorization (client credentials, scopes):
  <https://docs.commercetools.com/api/authorization>
- Query Predicates (`where`, `sort`, `limit`, `offset`, `withTotal`):
  <https://docs.commercetools.com/api/predicates/query>
- Endpoints: [products](https://docs.commercetools.com/api/projects/products),
  [orders](https://docs.commercetools.com/api/projects/orders),
  [customers](https://docs.commercetools.com/api/projects/customers)
- Limits (`limit` 0–500, `offset` maximum 10000, `withTotal=false`):
  <https://docs.commercetools.com/api/limits>
- Errors and 429 responses: <https://docs.commercetools.com/api/errors>

## Authentication and configuration

Each `extract()` call obtains one OAuth 2.0 token:

```
POST https://auth.{region}.commercetools.com/oauth/token
Authorization: Basic base64(client_id:client_secret)
Content-Type: application/x-www-form-urlencoded

grant_type=client_credentials&scope=<scope>
```

The scope defaults to `manage_project:{projectKey}` (the documented
catch-all, granting every API except API Clients) and can be narrowed to the
least-privilege read scopes `view_products:{projectKey}`,
`view_orders:{projectKey}`, or `view_customers:{projectKey}` via
`BALT_COMMERCETOOLS_SCOPE`. The token is sent as `Authorization: Bearer` on
every data request; there is no in-process retry (the orchestrator owns
backoff, and reruns are idempotent).

## Environment variables

Environment loading goes through `CommercetoolsSettings` (a
`pydantic-settings` `BaseSettings` class) whose field descriptions name each
variable, so `CommercetoolsSettings()` reads them directly. An explicit
constructor argument always wins over the environment, and a missing required
value raises an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_COMMERCETOOLS_PROJECT_KEY` | Project key (data-request path segment) | Yes, unless `project_key=` is passed | `project_key` |
| `BALT_COMMERCETOOLS_REGION` | Region hosting the project (e.g. `us-central1.gcp`) | Yes, unless `region=` is passed | `region` |
| `BALT_COMMERCETOOLS_CLIENT_ID` | OAuth2 client id (HTTP Basic) | Yes, unless `client_id=` is passed | `client_id` |
| `BALT_COMMERCETOOLS_CLIENT_SECRET` | OAuth2 client secret (HTTP Basic) | Yes, unless `client_secret=` is passed | `client_secret` |
| `BALT_COMMERCETOOLS_SCOPE` | OAuth2 scope override (default `manage_project:{projectKey}`) | No | `scope` |

Hosts are derived from the region, never hardcoded per environment: data base
`https://api.{region}.commercetools.com/{projectKey}`, authorization
`https://auth.{region}.commercetools.com/oauth/token`.

## Streams

All three streams window on the immutable `createdAt`, set
`primary_key=("id",)`, and load with `write_mode="overwrite_partition"`
keyed on `partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Only API-guaranteed (required)
fields are declared; commercetools returns sparse JSON, so a declared column
absent from *every* record of a fetched page raises as schema drift, while
absence from only some records emits NULL. Undeclared source fields are
dropped.

### `products`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `version` | `int64` | `version` |
| `created_at` | `timestamp[us, tz=UTC]` | window column: `createdAt` |
| `last_modified_at` | `timestamp[us, tz=UTC]` | `lastModifiedAt` |
| `product_type_id` | `string` | `productType.id` |
| `name` | `string` | `masterData.current.name` (canonical JSON of the `LocalizedString`) |
| `slug` | `string` | `masterData.current.slug` (canonical JSON of the `LocalizedString`) |
| `published` | `bool` | `masterData.published` |
| `has_staged_changes` | `bool` | `masterData.hasStagedChanges` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `orders`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `version` | `int64` | `version` |
| `created_at` | `timestamp[us, tz=UTC]` | window column: `createdAt` |
| `last_modified_at` | `timestamp[us, tz=UTC]` | `lastModifiedAt` |
| `order_state` | `string` | `orderState` |
| `total_price_cent_amount` | `int64` | `totalPrice.centAmount` |
| `total_price_currency` | `string` | `totalPrice.currencyCode` |
| `line_item_count` | `int64` | length of `lineItems` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `customers`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `version` | `int64` | `version` |
| `created_at` | `timestamp[us, tz=UTC]` | window column: `createdAt` |
| `last_modified_at` | `timestamp[us, tz=UTC]` | `lastModifiedAt` |
| `email` | `string` | `email` |
| `is_email_verified` | `bool` | `isEmailVerified` |
| `address_count` | `int64` | length of `addresses` |
| `authentication_mode` | `string` | `authenticationMode` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

## Pagination, splitting, and batching

Every request carries `sort=createdAt asc`, `sort=id asc`, `limit=500`
(the documented maximum), `withTotal=false`, and an advancing `offset`.
A short or empty page ends pagination. Because the documented maximum
`offset` is 10000, a page that would exceed the ceiling splits the window at
its midpoint and re-queries each half from offset 0 (recursing up to 32
levels) — never truncating; an unsplittable window raises an actionable
error naming the window. The whole window is materialized before the first
batch is yielded (a failed page can never emit partial results), rows are
sorted by `(createdAt, id)`, and emitted as deterministic 10,000-row
`pa.RecordBatch` slices matching `StreamSpec.schema` exactly.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.commercetools import CommercetoolsConnector

# Configuration comes from BALT_COMMERCETOOLS_PROJECT_KEY,
# BALT_COMMERCETOOLS_REGION, BALT_COMMERCETOOLS_CLIENT_ID,
# BALT_COMMERCETOOLS_CLIENT_SECRET (and optional BALT_COMMERCETOOLS_SCOPE);
# explicit constructor arguments win over the environment.
connector = CommercetoolsConnector(
    project_key="acme",
    region="us-central1.gcp",
    client_id="...",
    client_secret="...",
)

batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_commercetools_connector.py`; the contract-gate
fixture lives in `tests/contract_cases/commercetools.py`.