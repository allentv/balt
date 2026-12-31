# Bitly connector

Window-bounded extraction of a Bitly group's daily click summary and short
link inventory from the Bitly v4 API, so link performance and link metadata
load into Iceberg, Delta, or flat files like every other balt source.

## Endpoint and window mapping

Both streams read group-scoped endpoints under
`https://api-ssl.bitly.com/v4`:

- **`clicks`** — `GET /groups/{group_guid}/clicks` with `unit=day`,
  `units = (until − since).days + 2` (inclusive day bounds from the window
  plus one guard day, so the endpoint's relative bucketing can never omit
  the start day), and `unit_reference` always set explicitly from
  `window.end` (ISO-8601, URL-encoded) — the endpoint would otherwise
  default it to *now*. Client-side, each row's bucket day (the leading
  `YYYY-MM-DD` of `ts`) becomes UTC midnight and the row is emitted iff that
  midnight lies in `[start, end)`, so the inclusive query bounds never leak a
  boundary day. Consequences of daily granularity: a window starting after
  midnight excludes that day's row, a window ending after midnight includes
  the day whose midnight is inside it, and a fully sub-day window yields zero
  rows. Align windows to UTC days.
- **`links`** — `GET /groups/{group_guid}/bitlinks` with server-side
  `created_after = floor(start) − 1` / `created_before = ceil(end) + 1`
  (epoch seconds, guarded outward by one second because the bounds'
  inclusivity is undocumented), `size=100` pagination following
  `pagination.search_after` until no token is returned, and the exact
  client-side `[start, end)` filter on each link's parsed `created_at`.

All pages are buffered, filtered, and sorted before the first batch, so any
failure aborts with zero batches.

## API reference

- Bitly API reference: <https://dev.bitly.com/api-reference/>
- OpenAPI spec: <https://dev.bitly.com/v4/v4.json>

## Authentication and configuration

Authentication is `Authorization: Bearer <access token>` with a Bitly OAuth
personal access token obtained outside the connector. HTTP uses the standard
library (`urllib`) behind an injectable `transport=` seam — no extra
dependency, and tests substitute a fake transport instead of the network.

## Environment variables

Environment loading goes through `BitlySettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`BitlySettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_BITLY_ACCESS_TOKEN` | OAuth access token sent as `Authorization: Bearer` | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_BITLY_GROUP_GUID` | GUID of the Bitly group to extract | Yes, unless `group_guid=` is passed | `group_guid` |

## Streams

### `clicks`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `day` | `timestamp[us, tz=UTC]` | `ts` (leading `YYYY-MM-DD` → UTC midnight) |
| `clicks` | `int64` | `count` |
| `event_date` | `date32` | derived: UTC date of `day` |

### `links`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `link` | `string` | `link` |
| `long_url` | `string` | `long_url` |
| `title` | `string?` | `title` (absent → NULL) |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` |
| `archived` | `bool` | `archived` |
| `created_by` | `string?` | `created_by` (absent → NULL) |
| `tags` | `string` | `tags` as a compact JSON array (absent → `"[]"`) |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are ordered deterministically
(clicks by day; links by `(created_at, id)`) and batched at 10,000 rows.
Undeclared response fields are dropped; a declared field missing from a
successful response raises before any batch is emitted.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.bitly import BitlyConnector

connector = BitlyConnector()  # or access_token=..., group_guid=...
batches = connector.extract(
    "clicks",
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
- `connector.py` — implementation (config resolution, transport seam,
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_bitly_connector.py`.
