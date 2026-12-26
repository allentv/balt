# Ashby connector

Extracts fixed-schema, window-bounded streams of Ashby applications and
interview schedules into Arrow record batches, so balt pipelines can land the
hiring funnel in Iceberg, Delta, or flat files.

## Endpoint and window mapping

Extraction reads two JSON-RPC-style `POST` endpoints on the single host
`https://api.ashbyhq.com` and follows `cursor`/`nextCursor` pagination until
Ashby reports `moreDataAvailable: false`:

| Stream                | Endpoint                          | API key permission |
| --------------------- | --------------------------------- | ------------------ |
| `applications`        | `POST /application.list`          | `candidatesRead`   |
| `interview_schedules` | `POST /interviewSchedule.list`    | `interviewsRead`   |

**Windowing is fully client-side — there is no server-side time filter on the
window column.** Ashby's list request schemas carry only `limit`, `cursor`,
`syncToken` and creation-time/status filters (`createdAfter`/`createdBefore`)
— none of which can express a filter on `updatedAt`, the column the
`ExtractWindow` bounds. So each extract pages through the full result set
(`{"limit": 100}` on the first page, the returned `nextCursor` on each
follow-up) and applies the exact half-open `[start, end)` filter to each
record's parsed `updatedAt`: a record at exactly `start` is kept, a record at
exactly `end` is dropped. The stateful `syncToken` incremental mode is never
used — its token must persist between runs and expires after 14 days, which
contradicts the stateless `ExtractWindow` contract where every extract
derives its range from the window alone. Bounds come only from the window,
never from the wall clock.

Because page order is not part of the API's contract, collected rows are
sorted by `updatedAt` ascending with the record id as tie-breaker and emitted
in batches of 10,000, so re-extracting an unchanged window is deterministic.

## API reference

- [`POST /application.list` — Ashby API
  reference](https://developers.ashbyhq.com/reference/applicationlist)
- [`POST /interviewSchedule.list` — Ashby API
  reference](https://developers.ashbyhq.com/reference/interviewschedulelist)
- [Pagination and Incremental
  Synchronization](https://developers.ashbyhq.com/reference/pagination-and-incremental-sync)

## Authentication and configuration

Requests use HTTP Basic with the API key as the username and a blank password
(`curl -u API_KEY:`), plus `Accept: application/json; version=1`. The key must
carry the `candidatesRead` permission for `applications` and `interviewsRead`
for `interview_schedules`; a key missing one gets a 403 naming
`missing_endpoint_permission`.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `AshbySettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`AshbySettings()` reads them directly. An explicit constructor argument always
wins over the environment, and a missing value raises an error naming the
variable.

| Variable             | Purpose                                             | Required                           | Constructor override |
| -------------------- | --------------------------------------------------- | ---------------------------------- | -------------------- |
| `BALT_ASHBY_API_KEY` | Ashby API key (Basic auth username, blank password) | Yes, unless `api_key=` is passed   | `api_key`            |
| `BALT_ASHBY_BASE_URL`| Ashby API host, default `https://api.ashbyhq.com`   | No (has default)                   | `base_url`           |

## Streams

Fixed schemas (never introspected); responses are projected to exactly these
fields, and undeclared response fields (`source`, `customFields`,
`submitterClientIp`, …) are dropped. Declared fields missing from a successful
response raise before any batch is emitted.

### `applications`

| Column            | Type                    | Ashby source field                        |
| ----------------- | ----------------------- | ----------------------------------------- |
| `application_id`  | `string`                | `id` (primary key)                        |
| `created_at`      | `timestamp[us, tz=UTC]` | `createdAt`                               |
| `updated_at`      | `timestamp[us, tz=UTC]` | `updatedAt` (window column)               |
| `status`          | `string`                | `status`                                  |
| `candidate_id`    | `string`                | `candidate.id`                            |
| `candidate_name`  | `string`                | `candidate.name`                          |
| `candidate_email` | `string`                | `candidate.primaryEmailAddress.value`     |
| `stage_id`        | `string`                | `currentInterviewStage.id`                |
| `stage_title`     | `string`                | `currentInterviewStage.title`             |
| `job_id`          | `string`                | `job.id`                                  |
| `job_title`       | `string`                | `job.title`                               |
| `archived_at`     | `timestamp[us, tz=UTC]` | `archivedAt` (nullable)                   |
| `archive_reason`  | `string`                | `archiveReason` (nullable)                |
| `event_date`      | `date32`                | derived: UTC date of `updated_at`         |

### `interview_schedules`

| Column               | Type                    | Ashby source field                     |
| -------------------- | ----------------------- | -------------------------------------- |
| `schedule_id`        | `string`                | `id` (primary key)                     |
| `status`             | `string`                | `status`                               |
| `application_id`     | `string`                | `applicationId`                        |
| `interview_stage_id` | `string`                | `interviewStageId`                     |
| `created_at`         | `timestamp[us, tz=UTC]` | `createdAt`                            |
| `updated_at`         | `timestamp[us, tz=UTC]` | `updatedAt` (window column)            |
| `interview_events`   | `string`                | nested `interviewEvents` array, JSON with sorted keys and fixed separators |
| `event_date`         | `date32`                | derived: UTC date of `updated_at`      |

Load shape for both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.ashby import AshbyConnector

connector = AshbyConnector()  # or api_key=..., base_url=...
batches = connector.extract(
    "applications",
    ExtractWindow(
        start=datetime(2026, 4, 25, tzinfo=timezone.utc),
        end=datetime(2026, 4, 26, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport, cursor
  pagination, client-side window filter, projection, ordering, errors)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_ashby_connector.py`.
