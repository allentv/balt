# Cursor connector

Extracts fixed-schema, window-bounded streams from the Cursor Team Admin
API so pipelines can load per-member AI usage and security audit events
into Iceberg, Delta, or flat files. Two streams: `daily_usage`
(one row per member per UTC day) and `audit_logs` (one row per team
audit event).

## Install

No extra dependency: the connector ships in the core package and talks to
the API with the standard library (`urllib`) behind an injectable
`transport=` seam — plain `pip install balt-etl` is enough. There is no
`balt-etl[cursor]` extra.

## Prerequisites

- An **Enterprise team** plan: the Admin API is available to Enterprise
  teams only (the API key cannot even be created on lower tiers).
- A **Team Admin API key** from the dashboard's API Keys page
  (format `crsr_…`, shown once at creation) with access to the Admin API.

## Endpoint and window mapping

Bounds derive from `window.start`/`window.end` only — never the wall
clock — and stay half-open `[start, end)`:

| Stream | Endpoint | Window bound sent to the API | Stream time field |
| ------ | -------- | ---------------------------- | ----------------- |
| `daily_usage` | `POST /teams/daily-usage-data` | `startDate`/`endDate` epoch milliseconds in the JSON body (with `page`/`pageSize` always present) | `date` (epoch ms, immutable per member-day) |
| `audit_logs` | `GET /teams/audit-logs` | `startTime`/`endTime` ISO-8601 UTC query parameters (plus `page`/`pageSize`) | `timestamp` (ISO-8601, immutable per event) |

Neither endpoint documents its bound inclusiveness, so the request range
only narrows traffic: every returned record is re-checked client-side
against the exact half-open bounds of the segment that requested it.
Records with a missing, null, or unparsable window time are excluded
(SQL NULL semantics).

**30-day range cap:** both endpoints reject a request range longer than
30 days, so longer windows are split into consecutive half-open segments
of at most 30 days that exactly partition `[start, end)`, requested in
ascending order. A record sitting exactly on a segment boundary is
emitted by exactly one segment.

**Pagination:** each segment pages sequentially (1-indexed `page`;
`pageSize=1000` for `daily_usage`, `pageSize=500` for `audit_logs`) until
the API reports `hasNextPage: false` or a page returns fewer records than
requested. Requests are never parallelized.

## API reference

- Cursor Admin API: <https://cursor.com/docs/account/teams/admin-api>
- API overview (keys, availability): <https://cursor.com/docs/api.md>

## Authentication and configuration

HTTP Basic with the Team API key as the username and an empty password
(`Authorization: Basic base64("<api_key>:")`) on every data request.

## Environment variables

Loading goes through `CursorSettings` (a `pydantic-settings`
`BaseSettings` class); an explicit constructor argument always wins, and a
missing value raises an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_CURSOR_API_KEY` | Team API key used as the Basic-auth username | Yes, unless `api_key=` is passed | `api_key` |

## Streams

### `daily_usage`

Windowed on `date` (epoch milliseconds → `timestamp[us, tz=UTC]`),
partitioned by the derived `event_date`.

| Column | Type | Source field (`POST /teams/daily-usage-data` `data[]`) |
| ------ | ---- | ------------------------------------------------------ |
| `user_id` | `int64` | `userId` |
| `email` | `string` | `email` |
| `is_active` | `bool` | `isActive` |
| `date` | `timestamp[us, tz=UTC]` | window column: `date` (epoch ms) |
| `total_lines_added` | `int64` | `totalLinesAdded` |
| `total_accepts` | `int64` | `totalAccepts` |
| `composer_requests` | `int64` | `composerRequests` |
| `chat_requests` | `int64` | `chatRequests` |
| `agent_requests` | `int64` | `agentRequests` |
| `cmdk_usages` | `int64` | `cmdkUsages` |
| `subscription_included_reqs` | `int64` | `subscriptionIncludedReqs` |
| `api_key_reqs` | `int64` | `apiKeyReqs` |
| `usage_based_reqs` | `int64` | `usageBasedReqs` |
| `bugbot_usages` | `int64` | `bugbotUsages` |
| `most_used_model` | `string` | `mostUsedModel` (nullable) |
| `apply_most_used_extension` | `string` | `applyMostUsedExtension` (nullable) |
| `tab_most_used_extension` | `string` | `tabMostUsedExtension` (nullable) |
| `client_version` | `string` | `clientVersion` (nullable) |
| `event_date` | `date32` | derived: UTC date of `date` |

### `audit_logs`

Windowed on `timestamp` (ISO-8601 → `timestamp[us, tz=UTC]`), partitioned
by the derived `event_date`.

| Column | Type | Source field (`GET /teams/audit-logs` `events[]`) |
| ------ | ---- | -------------------------------------------------- |
| `event_id` | `string` | `event_id` |
| `timestamp` | `timestamp[us, tz=UTC]` | window column: `timestamp` |
| `user_email` | `string` | `user_email` |
| `event_type` | `string` | `event_type` |
| `application_type` | `string` | `application_type` |
| `ip_address` | `string` | `ip_address` |
| `event_data` | `string` | `event_data`, canonical JSON (`sort_keys`, compact) |
| `event_date` | `date32` | derived: UTC date of `timestamp` |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so window re-extraction overwrites
exactly the touched partitions.

## Rate limits and cadence

Both endpoints are limited to **20 requests per minute per team**. The
connector requests sequentially with large page sizes and **never retries
in-process**: on HTTP 429 it raises an error carrying the response's
`Retry-After` value, and the orchestrator re-runs the same window (which
stays idempotent). `daily_usage` data is aggregated hourly and Cursor
recommends polling at most once per hour — that cadence belongs to the
orchestrator; windows keyed on completed days are stable, while a window
covering the current day can capture still-settling counts upstream.

## Failure behavior

Connection failures raise a chained `ConnectionError`; HTTP 401/403 raises
an actionable error naming the endpoint and the likely causes (invalid,
revoked, or under-scoped key); malformed bodies raise naming the
endpoint — all before any batch is emitted. A declared column absent from
every record of a fetched page raises naming the stream and column with
zero batches; undeclared source fields are dropped.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.cursor import CursorConnector

# BALT_CURSOR_API_KEY is read from the environment when api_key is omitted
connector = CursorConnector()
batches = connector.extract(
    "audit_logs",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 8, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings resolution, transport seam,
  window → segments → requests, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_cursor_connector.py`; the contract-gate
factory lives in `tests/contract_cases/cursor.py`.