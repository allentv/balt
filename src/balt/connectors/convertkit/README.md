# ConvertKit (Kit) connector

Window-bounded source connector for the [Kit (formerly ConvertKit) API
v4](https://developers.kit.com/api-reference/overview). It extracts two
fixed-schema streams — `subscribers` and `campaigns` — so balt pipelines can
load creator-account marketing data into Iceberg, Delta, or flat files under
the same projection, window, idempotency, and failure obligations as the
other connectors. HTTP is standard-library `urllib` behind an injectable
`transport=` seam: no SDK, no optional extra.

## Endpoint and window mapping

All requests go to `https://api.kit.com/v4`. Bounds are derived solely from
`ExtractWindow` (`window.start`/`window.end`) — never the wall clock — and
every returned record is re-checked client-side against the half-open
interval `[start, end)` on `created_at`, so the API's filter granularity can
never widen or narrow the window.

### `subscribers` → `GET /v4/subscribers`

- Request parameters: `status=all` (the endpoint defaults to active-only),
  `sort_field=created_at`, `sort_order=asc`, `per_page=500`, plus day-padded
  `created_after`/`created_before` derived from the window (one day of
  padding on each side, so inclusive/exclusive date semantics at the API
  cannot drop a boundary record).
- Exact boundaries are decided by the connector: a record whose `created_at`
  equals the window start is emitted; one at the window end is not.

### `campaigns` → `GET /v4/broadcasts`

Kit v4 renamed campaigns to broadcasts. The endpoint's only date filters
(`sent_after`/`sent_before`) act on *send* time, not creation time, so
passing them would query the wrong column. The connector therefore sends
only `per_page=500` and filters client-side on `created_at` (full scan per
window; broadcast counts are typically modest).

### Pagination

Both endpoints are cursor-paginated: the connector follows
`pagination.has_next_page` / `pagination.end_cursor` (next page request:
`after=<end_cursor>`) until the API reports no further page, so records
beyond the first page are still emitted.

### Determinism

Pages are collected first, then ordered by `(created_at, id)` ascending and
batched at 10,000 rows. Page arrival order never leaks into the stream, and
re-running an unchanged window produces identical batches.

## API reference

- [API overview](https://developers.kit.com/api-reference/overview)
- [Authentication](https://developers.kit.com/api-reference/authentication)
- [Pagination](https://developers.kit.com/api-reference/pagination)
- [List subscribers](https://developers.kit.com/api-reference/subscribers/list-subscribers)
- [List broadcasts](https://developers.kit.com/api-reference/broadcasts/list-broadcasts)

## Authentication and configuration

Kit v4 API keys are sent **only** in the `X-Kit-Api-Key` header. The
connector never puts the key in a URL and never sends it as
`Authorization: Bearer` (the v4 API reads `Bearer` as an OAuth token and
returns 401).

The key comes from the constructor `api_key` argument or the environment.
Environment loading goes through `ConvertKitSettings` (a `pydantic-settings`
`BaseSettings` class) whose field description names the variable, so
`ConvertKitSettings()` reads it directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_CONVERTKIT_API_KEY` | Kit API v4 key, sent in the `X-Kit-Api-Key` header | Yes, unless `api_key=` is passed | `api_key` |

## Streams

### `subscribers`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `int64` | `id` |
| `email_address` | `string` | `email_address` |
| `state` | `string` | `state` |
| `first_name` | `string` | `first_name` (nullable) |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` — window column |
| `updated_at` | `timestamp[us, tz=UTC]` | `updated_at` (nullable) |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `campaigns`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `int64` | `id` |
| `subject` | `string` | `subject` |
| `status` | `string` | `status` |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` — window column |
| `send_at` | `timestamp[us, tz=UTC]` | `send_at` (nullable) |
| `published_at` | `timestamp[us, tz=UTC]` | `published_at` (nullable) |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Response fields outside these
tables (`fields`, `tags`, `attribution`, `content`, …) are never emitted; a
declared field missing from every record of a successful response raises
with zero batches emitted (schema drift is never NULL-filled).

Note: `subscribers` is windowed on `created_at`, so a subscriber modified
after creation is not re-emitted in a later window — downstream merge on `id`
is the reconciliation path.

## Usage

```python
from datetime import UTC, datetime

from balt.contracts import ExtractWindow
from balt.connectors.convertkit import ConvertKitConnector

connector = ConvertKitConnector()  # or api_key="kit-v4-key"
batches = connector.extract(
    "subscribers",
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
- `connector.py` — implementation (settings, transport seam, window → query,
  pagination, projection, ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_convertkit_connector.py`; the contract-gate
case is `tests/contract_cases/convertkit.py`.