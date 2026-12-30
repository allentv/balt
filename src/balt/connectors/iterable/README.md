# Iterable connector

Extracts fixed-schema, window-bounded campaign and catalog-item streams
from Iterable's Catalog and campaign listing APIs into Arrow record
batches, so balt pipelines can land marketing metadata in Iceberg, Delta,
or flat files.

## Endpoint and window mapping

Two stream families, both derived solely from the `ExtractWindow` (never
the wall clock):

- **Campaigns** — `GET {base_url}/api/campaigns` with `page` (starting at
  1), `pageSize=1000`, and `sort=+createdAt` (ascending — part of the
  request contract, not an optimization). Pages are followed by the
  `nextPageUrl` Iterable returns, verbatim. Because the server orders the
  whole result set ascending by `createdAt`, extraction **stops paging** at
  the first page whose earliest `createdAt` is at or after `window.end` —
  no later page can hold in-window records (see the behavior note below).
- **Catalog items** — `GET {base_url}/api/catalogs/{catalogName}/items`
  with `page`/`pageSize` iteration until a short or empty page reports the
  catalog exhausted. The endpoint exposes no time filter and no sort, so
  extraction full-scans the bound catalog and filters client-side; cost is
  proportional to catalog size, not window size.

Bounds are half-open `[start, end)`. Every parsed window timestamp
(`createdAt` / `lastModified`, epoch milliseconds) is re-checked against
`[start, end)` while rows are built, so boundary decisions belong to the
connector, not the API: a record at exactly `start` is kept, a record at
exactly `end` is dropped. Rows are ordered by ascending `created_at` then
`id` for campaigns, and by ascending `item_id` for catalog items, so
re-extracting an unchanged window is deterministic regardless of page
arrival order.

Behavior note (early stop): the campaigns early stop relies on Iterable
honoring `sort=+createdAt` across the whole result set. The client-side
half-open filter still keeps every emitted row correct if the server ever
returned unordered pages — the failure mode would be skipped pages (extra
fetching is never harmful), so verify sort behavior against your project
if campaigns are created continuously during extraction.

## API reference

- [Iterable API endpoints and sample payloads — campaigns, catalogs, and
  pagination](https://support.iterable.com/hc/en-us/articles/204780579-Iterable-API-Endpoints-and-Sample-Payloads)
- [Getting started with Iterable's API — authentication, base URLs by data
  center, and interactive docs](https://support.iterable.com/hc/en-us/articles/41044692130196-Getting-Started-with-Iterable-s-API)

## Authentication and configuration

Every request carries the project's API key in the `Api-Key` header
(keys are scoped to one project + data center; create one in Iterable under
Integrations → API keys). The key and base URL come from constructor
arguments or the environment — never from hardcoded values.

HTTP uses the standard library (`urllib`) behind an injectable
`transport=` seam — no extra dependency, and tests substitute a fake
transport instead of the network.

## Environment variables

Environment loading goes through `IterableSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`IterableSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing key raises an error naming
the variable.

| Variable                 | Purpose                                          | Required                          | Constructor override |
| ------------------------ | ------------------------------------------------ | --------------------------------- | -------------------- |
| `BALT_ITERABLE_API_KEY`  | API key sent in the `Api-Key` header             | Yes, unless `api_key=` is passed  | `api_key`            |
| `BALT_ITERABLE_BASE_URL` | API base URL; defaults to `https://api.iterable.com` (USDC) | No — EU (EDC) projects set `https://api.eu.iterable.com` | `base_url` |

## Streams

### `campaigns`

Fixed schema (never introspected); responses are projected to exactly
these fields, and undeclared response fields (Iterable may add fields at
any time) are dropped. Declared fields missing from a successful response
raise before any batch is emitted; a declared field that is present but
`null`/absent on individual records emits NULL.

| Column            | Type                    | Iterable source field |
| ----------------- | ----------------------- | --------------------- |
| `id`              | `int64`                 | `id`                  |
| `name`            | `string`                | `name`                |
| `type`            | `string`                | `type` (`Blast`\|`Triggered`) |
| `campaign_state`  | `string` (nullable)     | `campaignState`       |
| `message_medium`  | `string` (nullable)     | `messageMedium`       |
| `template_id`     | `int64` (nullable)      | `templateId`          |
| `created_at`      | `timestamp[us, tz=UTC]` | `createdAt` (window column) |
| `updated_at`      | `timestamp[us, tz=UTC]` (nullable) | `updatedAt` |
| `start_at`        | `timestamp[us, tz=UTC]` (nullable) | `startAt`   |
| `ended_at`        | `timestamp[us, tz=UTC]` (nullable) | `endedAt`   |
| `send_size`       | `int64` (nullable)      | `sendSize`            |
| `labels`          | `string` (nullable)     | `labels` (compact JSON array) |
| `event_date`      | `date32`                | derived: UTC date of `created_at` |

### `catalog_items` (one stream per bound catalog)

Each entry of `catalogs={"<stream-name>": "<catalog-name>"}` declares one
stream bound to that catalog name (the slack channel-binding shape); the
connector never introspects the API to discover catalogs or columns, and
`streams()` returns `campaigns` plus one spec per binding without touching
the network. Extracting an undeclared stream name raises an error listing
the declared names.

| Column          | Type                    | Iterable source field |
| --------------- | ----------------------- | --------------------- |
| `catalog_name`  | `string`                | `catalogName`         |
| `item_id`       | `string`                | `itemId` (ordering key) |
| `last_modified` | `timestamp[us, tz=UTC]` | `lastModified` (window column) |
| `value`         | `string` (nullable)     | `value` (compact JSON; NULL when the API returns none) |
| `event_date`    | `date32`                | derived: UTC date of `last_modified` |

Load shape for both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

Failures are actionable: non-2xx responses raise `IterableAPIError` with
the HTTP status, endpoint, and Iterable's own `code`/`msg` (so a `403`
bad/under-scoped key or a `404` missing catalog surfaces the API's
message); malformed payloads raise `ValueError` naming the endpoint and
parse context; transport failures become a chained
`ConnectionError("iterable connection failed: ...")`. No failed extract
emits any batch.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.iterable import IterableConnector

connector = IterableConnector(  # or api_key=..., base_url=... / BALT_ITERABLE_*
    catalogs={"product_items": "products"},
)
batches = connector.extract(
    "product_items",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
  (`CAMPAIGNS_SPEC`, `CATALOG_ITEMS_SPEC`, `catalog_items_spec`)
- `connector.py` — implementation (settings resolution, transport seam,
  window → request, pagination, early stop, boundary filter, projection,
  ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_iterable_connector.py`.
