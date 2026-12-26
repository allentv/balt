# Zoom connector

Extracts fixed-schema, window-bounded streams of Zoom account users, meeting
definitions, and cloud recording metadata into Arrow record batches, so balt
pipelines can land Zoom activity in Iceberg, Delta, or flat files.

## Endpoint and window mapping

| Stream | Endpoint | Window column | Server-side time filter |
| ------ | -------- | ------------- | ----------------------- |
| `users` | `GET /users` | `created_at` | none — filtered client-side |
| `meetings` | `GET /users/{userId}/meetings` (per user) | `created_at` | none — filtered client-side |
| `recordings` | `GET /users/{userId}/recordings` (per user) | `recording_start` | date-only `from`/`to`, re-checked client-side |

Bounds derive solely from `window.start`/`window.end` — never the wall clock —
and are enforced half-open `[start, end)` while rows are built, so boundary
decisions belong to the connector: a record at exactly `start` is kept, a
record at exactly `end` is dropped, regardless of how the API treats
boundaries.

The recordings endpoint filters by date only, with a documented maximum range
of one month per request, so the connector slices the window into
non-overlapping yyyy-mm-dd `from`/`to` day ranges derived from the window
alone (each range stays within one calendar month; the next range starts the
day after the previous one ends) and enforces the exact half-open boundary
client-side. Rows are deduplicated by
`(recording_start, uuid, recording_type, file_type)`, so even an endpoint that
returns the same recording for two adjacent ranges emits it exactly once.

Pagination follows every `next_page_token` to exhaustion at `page_size=300`
(the documented maximum for these endpoints) with all other query parameters
repeated identically.

## API reference

- [`GET /users` — List users](https://developers.zoom.us/docs/api/users/)
- [`GET /users/{userId}/meetings` — List meetings](https://developers.zoom.us/docs/api/meetings/)
- [`GET /users/{userId}/recordings` — List all recordings](https://developers.zoom.us/docs/api/meetings/)
- [OAuth overview (server-to-server account credentials)](https://developers.zoom.us/docs/integrations/oauth/)
- [Pagination](https://developers.zoom.us/docs/api/pagination/)

## Authentication and configuration

The connector sends `Authorization: Bearer <access_token>` on every request
and never mints, refreshes, or stores OAuth tokens itself. Mint a
server-to-server token outside the connector (cron, secret store):

```bash
curl -X POST 'https://zoom.us/oauth/token' \
  -u '<client_id>:<client_secret>' \
  -d 'grant_type=account_credentials&account_id=<account_id>'
```

The token expires after 3600 seconds and has no refresh token; rotate it and
rerun. A token that expires mid-extract surfaces as a 401 naming the endpoint
and Zoom's error message, with zero batches emitted.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `ZoomSettings` (a `pydantic-settings`
`BaseSettings` class) whose field description names the variable, so
`ZoomSettings()` reads it directly. An explicit constructor argument always
wins over the environment, and a missing value raises an error naming the
variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_ZOOM_ACCESS_TOKEN` | OAuth access token sent as the bearer token | Yes, unless `access_token=` is passed | `access_token` |

## Streams

### `users`

Fixed schema (never introspected); responses are projected to exactly these
fields, and undeclared response fields Zoom may add at any time are dropped.
Declared fields missing from a successful response raise before any batch is
emitted; a field absent from only some records emits NULL.

| Column | Type | Zoom source field |
| ------ | ---- | ----------------- |
| `id` | `string` | `id` |
| `email` | `string` | `email` |
| `first_name` | `string` | `first_name` |
| `last_name` | `string` | `last_name` |
| `type` | `int64` | `type` (plan type) |
| `status` | `string` | `status` |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` (window column) |
| `last_login_time` | `timestamp[us, tz=UTC]` (nullable) | `last_login_time` |
| `timezone` | `string` (nullable) | `timezone` |
| `dept` | `string` (nullable) | `dept` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

`created_at` follows Zoom's documented (odd) semantics — the date and time of
the user's latest login type was created — but it is stable across later
logins, which is what windowing and idempotency need. `last_login_time` is
informational only and never used for windowing.

### `meetings`

Enumerates the account's users first (`GET /users`, following pagination,
`status=active`), then `GET /users/{userId}/meetings?type=scheduled` for each
user, windowed client-side on the meeting's `created_at`. `user_id` records
which enumerated user's endpoint returned the meeting.

| Column | Type | Zoom source field |
| ------ | ---- | ----------------- |
| `id` | `int64` | `id` (meeting number) |
| `user_id` | `string` | enumerated account user |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` (window column) |
| `topic` | `string` (nullable) | `topic` |
| `agenda` | `string` (nullable) | `agenda` |
| `duration` | `int64` (nullable) | `duration` (minutes) |
| `start_time` | `timestamp[us, tz=UTC]` (nullable) | `start_time` |
| `type` | `int64` (nullable) | `type` (1 instant, 2 scheduled, 8 recurring) |
| `join_url` | `string` (nullable) | `join_url` |
| `host_id` | `string` (nullable) | `host_id` |
| `timezone` | `string` (nullable) | `timezone` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Scope limitation: with the API's default `type=scheduled`, Zoom returns valid
previous, live, and upcoming scheduled meetings — **instant meetings are not
returned**, and unexpired definitions only, so a historical `meetings` window
can be empty even though meetings happened. This is an API scope limitation,
not a connector bug.

### `recordings`

Enumerates the account's users, then requests each user's recordings with the
window-derived date ranges described above — **one row per recording file**:
each `recording_files[]` entry is flattened with its parent meeting context.
Windowed on `recording_start`; `meeting_id`, `recording_end`,
`recording_type`, and `file_size` are absent for some file types (for example
`CC`/`TIMELINE` files) and emit NULL there.

| Column | Type | Zoom source field |
| ------ | ---- | ----------------- |
| `uuid` | `string` | parent meeting `uuid` |
| `meeting_id` | `string` | recording file `meeting_id` |
| `host_id` | `string` | parent meeting `host_id` |
| `topic` | `string` (nullable) | parent meeting `topic` |
| `start_time` | `timestamp[us, tz=UTC]` (nullable) | parent meeting `start_time` |
| `duration` | `int64` (nullable) | parent meeting `duration` |
| `recording_start` | `timestamp[us, tz=UTC]` | file `recording_start` (window column) |
| `recording_end` | `timestamp[us, tz=UTC]` (nullable) | file `recording_end` |
| `recording_type` | `string` (nullable) | file `recording_type` |
| `file_type` | `string` (nullable) | file `file_type` |
| `file_size` | `int64` (nullable) | file `file_size` |
| `status` | `string` (nullable) | file `status` |
| `play_url` | `string` (nullable) | file `play_url` |
| `download_url` | `string` (nullable) | file `download_url` |
| `event_date` | `date32` | derived: UTC date of `recording_start` |

All three streams share the load shape: `write_mode="overwrite_partition"`
keyed on `partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are ordered deterministically —
`(created_at, id)` for users, `(created_at, user_id, id)` for meetings,
`(recording_start, uuid, recording_type, file_type)` for recordings — so
re-extraction of an unchanged window is byte-identical.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.zoom import ZoomConnector

connector = ZoomConnector()  # or access_token=... (BALT_ZOOM_ACCESS_TOKEN)
batches = connector.extract(
    "recordings",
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
- `connector.py` — implementation (config resolution, transport seam, window →
  query parameters, pagination, date chunking, boundary filter, projection,
  ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_zoom_connector.py`.
