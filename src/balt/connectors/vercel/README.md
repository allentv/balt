# Vercel connector

Window-bounded extraction from the [Vercel REST API](https://vercel.com/docs/rest-api)
into fixed-schema Arrow batches: deployment history (`GET /v7/deployments`)
and project inventory (`GET /v10/projects`), so pipelines can load them into
Iceberg, Delta, or flat files under the same projection and window rules as
the other balt connectors. Read-only — no mutation endpoints.

Install: nothing extra to install — the HTTP transport is the Python standard
library, so plain `pip install balt-etl` is enough. There is no
`balt-etl[vercel]` extra.

## Endpoint and window mapping

| Stream | Endpoint | Server-side pre-filter | Client-side check |
| ------ | -------- | ---------------------- | ----------------- |
| `deployments` | `GET /v7/deployments` | `since=<start ms>`, `until=<end ms>` (JavaScript epoch milliseconds of the window's `created` bounds) | every record re-checked against exact half-open `[start, end)` on `created_at` |
| `projects` | `GET /v10/projects` | none — the API's `since`/`until`/`from` filter on *updated* time, which would drop projects created inside the window but updated after it | every record checked against exact half-open `[start, end)` on `created_at` |

Bounds derive only from `ExtractWindow` (never the wall clock); the
server-side time filter is a traffic pre-filter and never decides
membership. A record whose window time is missing or NULL is excluded
without raising, exactly like a SQL range predicate.

## API reference

- [Vercel REST API](https://vercel.com/docs/rest-api) (auth, team scoping,
  rate limits)
- [List deployments](https://vercel.com/docs/rest-api/deployments/list-deployments)
  (`GET /v7/deployments`)
- [Retrieve a list of projects](https://vercel.com/docs/rest-api/projects/retrieve-a-list-of-projects)
  (`GET /v10/projects`)
- [Rate limits](https://vercel.com/docs/limits#rate-limits) (`429` responses
  report `Retry-After` and `X-RateLimit-*`)

## Authentication and configuration

Requests authenticate with `Authorization: Bearer <token>` (an
[account access token](https://vercel.com/accounts/access-tokens)). HTTP uses
the standard library (`urllib`) behind an injectable `transport=` seam — no
extra dependency, and tests substitute a fake transport instead of the
network.

Environment loading goes through `VercelSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`VercelSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing token raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_VERCEL_TOKEN` | Vercel access token used for authentication | Yes, unless `token=` is passed | `token` |
| `BALT_VERCEL_TEAM_ID` | Optional team scope; appended to every request URL as `teamId` | No | `team_id` |

## Streams

### `deployments`

Window field: `created_at` (the immutable `created` timestamp, JavaScript
epoch milliseconds → `timestamp[us, tz=UTC]`).

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `project_id` | `string` | `projectId` |
| `name` | `string` | `name` |
| `url` | `string` (nullable) | `url` (null while incomplete) |
| `ready_state` | `string` | `readyState` |
| `state` | `string` (nullable) | `state` |
| `target` | `string` (nullable) | `target` |
| `created_at` | `timestamp[us, tz=UTC]` | window column: `created` |
| `ready_at` | `timestamp[us, tz=UTC]` (nullable) | `ready` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Pagination walks newest-to-oldest: `pagination.next` is fed back as `until`
while `since` stays at the window start (the official Vercel CLI's cursor
direction), stopping when the cursor is absent, at or before the window
start, or unchanged from the previous request.

### `projects`

Window field: `created_at` (the optional `createdAt` timestamp →
`timestamp[us, tz=UTC]`; a project without one is excluded from every
window).

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `name` | `string` | `name` |
| `account_id` | `string` | `accountId` |
| `framework` | `string` (nullable) | `framework` |
| `created_at` | `timestamp[us, tz=UTC]` (nullable) | window column: `createdAt` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Pagination walks the `from` continuation cursor (`pagination.next`) until it
is absent or repeats; no server-side time filter is sent (see above).

Both streams: records are deduplicated by id across pages, every page is
fetched before the first batch, rows are sorted by `(created_at, id)`, and
output is sliced into deterministic 10,000-row batches. Load shape:
`write_mode="overwrite_partition"` keyed on `partition_by=("event_date",)`,
so re-extracting the same window overwrites exactly the touched partitions.

## Failures

HTTP errors raise `VercelAPIError` naming endpoint and status (401/403 also
name `BALT_VERCEL_TOKEN`/`BALT_VERCEL_TEAM_ID`; 429 additionally surfaces
`Retry-After` and the `X-RateLimit-*` headers verbatim). Connection failures
raise a chained `ConnectionError`. There is **no in-process retry** — the
orchestrator re-runs the same window, which stays idempotent. A declared
column missing from every record of a fetched page raises with zero batches
emitted; undeclared source fields are dropped.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.vercel import VercelConnector

connector = VercelConnector()  # or token=..., team_id=...
batches = connector.extract(
    "deployments",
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
  window → query, pagination, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_vercel_connector.py`.
