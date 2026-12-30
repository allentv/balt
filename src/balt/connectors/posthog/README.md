# PostHog connector

Window-bounded extraction from [PostHog](https://posthog.com)'s Query API into
fixed-schema Arrow streams: raw product-analytics `events` and daily
`active_users` counts for a project. HTTP and JSON use only the standard
library — no SDK, no extra dependency — and every request is derived from the
`ExtractWindow` you pass, so reruns of the same window against an unchanged
source are deterministic and idempotent.

## Endpoint and window mapping

Queries go to `POST {host}/api/environments/{project_id}/query/` with a
blocking `{"query": {"kind": "HogQLQuery", ...}}` body and
`Authorization: Bearer <personal API key>`.

- **`events`** — HogQL predicate `timestamp >= '<start>' AND timestamp <
  '<end>'` with **literal UTC bounds rendered from `window.start` /
  `window.end` only** (never `now()`, relative intervals, or wall-clock
  time). Every returned row is then re-checked client-side against the
  half-open interval `[start, end)`, so rows are kept at `start` and dropped
  at `end` even if an instance interprets the naive literals in another
  timezone. `event_date` is derived from the row's UTC timestamp.
- **`active_users`** — the predicate spans the inclusive UTC days covering
  the window (`toDate(timestamp)` grouped by day with `uniq(distinct_id)`),
  a coarse over-fetch; returned day rows are re-filtered so a day is emitted
  only when its **UTC midnight lies in `[start, end)`** (day granularity —
  the same trade-off as the google-ads connector).

### Keyset pagination (no `OFFSET`)

`events` pages with `ORDER BY timestamp ASC, uuid ASC LIMIT 10000` and an
inclusive keyset cursor (`timestamp >= <last>`), repeating the window bounds
on every page, until a page returns fewer rows than requested. Rows sharing
the page-boundary timestamp are deduplicated by `uuid`, so every in-window
event is emitted exactly once. **`OFFSET` is never used**: PostHog rejects it
for personal API keys with HTTP 400 and documents keyset pagination instead
(see the API reference below). A pathological full page that yields no new
rows raises an actionable error rather than looping.

## API reference

- Query API and pagination tips: <https://posthog.com/docs/api/queries>
- HogQL / SQL reference (tables, `toDate`, `uniq`): <https://posthog.com/docs/sql>

> PostHog documents `/query` as ad-hoc and may rate-limit recurring
> programmatic queries; 429s surface as actionable errors the orchestrator
> schedules around. For continuous whole-project syncing, PostHog points at
> batch exports — this connector's pull use case is bounded per-window
> extraction.

## Authentication and configuration

Create a **personal API key** with the `query:read` scope
(posthog.com → Settings → Personal API keys). The key and project id come
from constructor arguments or the environment; the host defaults to US Cloud
and can point at EU Cloud or a self-hosted instance. HTTP uses the standard
library (`urllib`) behind an injectable `transport=` seam — tests substitute
a fake transport instead of the network. Credentials are never hardcoded.

## Environment variables

Environment loading goes through `PostHogSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`PostHogSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_POSTHOG_API_KEY` | Personal API key with the `query:read` scope | Yes, unless `api_key=` is passed | `api_key` |
| `BALT_POSTHOG_PROJECT_ID` | Project id the queries run against | Yes, unless `project_id=` is passed | `project_id` |
| `BALT_POSTHOG_HOST` | Instance base URL — defaults to US Cloud `https://us.i.posthog.com`; EU Cloud is `https://eu.i.posthog.com`, self-hosted is the instance URL | No | `host` |

## Streams

### `events`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `event_date` | `date32` | derived: UTC date of `timestamp` |
| `timestamp` | `timestamp[us, tz=UTC]` | `timestamp` |
| `uuid` | `string` | `uuid` |
| `event` | `string` | `event` |
| `distinct_id` | `string` | `distinct_id` |
| `session_id` | `string` (nullable) | `properties.$session_id`, NULL when absent |
| `properties` | `string` | `properties` as compact JSON, sorted keys |

Emission order: `timestamp` ascending, then `uuid` ascending (total order).

### `active_users`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `event_date` | `date32` | `toDate(timestamp)` |
| `active_users` | `int64` | `uniq(distinct_id)` per day |

Emission order: `event_date` ascending.

Both streams use `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.posthog import PostHogConnector

connector = PostHogConnector()  # or api_key=..., project_id=..., host=...
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → HogQL, keyset pagination, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_posthog_connector.py`.
