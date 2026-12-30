# Kisi connector

Extracts four fixed-schema, window-bounded streams — `groups`, `users`,
`locks` (Kisi's doors), and `events` (the access/audit history) — from the
[Kisi REST API](https://api.kisi.io/docs) into Arrow record batches, so balt
pipelines can load physical-access-control data into Iceberg, Delta, or flat
files.

## Install

No extra dependency: the HTTP transport is the Python standard library, so
plain `pip install balt-etl` is enough (no `balt-etl[kisi]` extra exists).

## Endpoint and window mapping

All four streams window on the immutable `created_at` field, derived solely
from the `ExtractWindow` and re-checked client-side against the half-open
`[start, end)` interval — the connector never reads the wall clock.

| Stream | Endpoint | Server-side narrowing | Paging |
| --- | --- | --- | --- |
| `groups` | `GET /groups` | none (client-side filter decides) | `limit=250` + ascending `offset` |
| `users` | `GET /users` | none (client-side filter decides) | `limit=100` + ascending `offset` |
| `locks` | `GET /locks` | none (client-side filter decides) | `limit=250` + ascending `offset` |
| `events` | `POST /event_sets` then `GET /event_sets/{id}` | ISO-8601 creation-date `interval` (max 90 days) | `limit=50` + `cursor` |

- **Offset scanning:** the three entity collections expose no time filter, so
  each is scanned once per extract with a fixed page size and ascending
  `offset`; a short page ends the scan. A full page at the API's documented
  20,000-offset ceiling raises an actionable error instead of truncating.
  Windowed rows are sorted by `(created_at, id)` and emitted in 10,000-row
  batches, so reruns over an unchanged organization are byte-identical.
- **Event sets:** the retired `GET /events` endpoint was replaced by
  `POST /event_sets` (an ISO-8601 `Start/End` interval, at most **90 days**)
  plus `GET /event_sets/{id}`. A window wider than 90 days is split at its
  midpoint (also when the API rejects an interval with a 422) and each half
  is queried separately, so every matching event is emitted exactly once —
  never truncated. The set is polled until `status` is `finished` (a `failed`
  status raises naming the event set), then pages follow `cursor` until it is
  null or a page holds no events. Every event is still re-checked against the
  exact half-open window, whatever inclusiveness the API applies.
- **Rate limits:** the API documents 5 requests per second per user (1 per
  second for `POST /event_sets`); requests are strictly sequential, page sizes
  are the documented per-endpoint maxima, and an HTTP 429 raises an actionable
  error naming the endpoint, status, and those limits — the connector never
  retries in-process, so the orchestrator's idempotent rerun decides.
- **Read-only posture:** every request is a `GET` except `POST /event_sets`,
  which only materializes a read-only snapshot of existing events. No unlock,
  CRUD, report, import, or guest-creation endpoint is ever called.

## API reference

- Kisi OpenAPI document served by the official reference at
  <https://api.kisi.io/docs> (source: `https://api.getkisi.com/openapi/apps.yaml`)
- [Get started with the Kisi API](https://docs.kisi.io/platform/apis/get_started/add_necessary_headers/)
- [API deprecations (event sets supersede `/events`)](https://docs.kisi.io/platform/apis/deprecations/)

## Authentication and configuration

Every request carries `Authorization: KISI-LOGIN <api_key>` plus JSON
`Accept`/`Content-Type` headers. API keys are created per integration under
My Account → API; keys require **organization admin/owner** rights and expire
after 6 months of inactivity. A 401/403 raises an actionable error naming the
endpoint and status. HTTP uses only the standard library (`urllib`) behind an
injectable `transport=` seam — tests substitute a fake transport instead of
the network.

## Environment variables

Loaded through `KisiSettings` (a `pydantic-settings` `BaseSettings` class
whose field description names the variable); an explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_KISI_API_KEY` | API key sent as `Authorization: KISI-LOGIN <api_key>` | Yes, unless `api_key=` is passed | `KisiConnector(api_key=...)` |

## Streams

Fixed schemas (see `schemas.py`); all timestamps are
`timestamp[us, tz="UTC"]`. Responses are projected onto exactly these
columns — undeclared source fields (including deprecated ones such as
`members_count`, and object maps such as `metadata`/`details`/`via`) are
dropped; a declared column absent from every record of a fetched page raises
naming the stream and column before any batch is emitted. Every column is
nullable: JSON-absent ≡ SQL `NULL`, and a null `created_at` excludes the
record from the window.

### `groups` — `GET /groups`

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | int64 |
| `name` | `name` | string |
| `description` | `description` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `users_count` | `users_count` | int64 |
| `place_id` | `place_id` | int64 |
| `geofence_restriction_enabled` | `geofence_restriction_enabled` | bool |
| `geofence_restriction_radius` | `geofence_restriction_radius` | float64 |
| `primary_device_restriction_enabled` | `primary_device_restriction_enabled` | bool |
| `managed_device_restriction_enabled` | `managed_device_restriction_enabled` | bool |
| `proximity_restriction_enabled` | `proximity_restriction_enabled` | bool |
| `time_restriction_enabled` | `time_restriction_enabled` | bool |
| `time_restriction_time_zone` | `time_restriction_time_zone` | string |
| `tap_to_access_restriction_enabled` | `tap_to_access_restriction_enabled` | bool |
| `login_enabled` | `login_enabled` | bool |
| `reader_restriction_enabled` | `reader_restriction_enabled` | bool |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `users` — `GET /users`

Kisi's member records (`GET /members` is deprecated in the official OpenAPI).

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | int64 |
| `name` | `name` | string |
| `email` | `email` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `access_enabled` | `access_enabled` | bool |
| `scim_access_enabled` | `scim_access_enabled` | bool |
| `last_accessed_at` | `last_accessed_at` | timestamp[us, UTC] |
| `notes` | `notes` | string |
| `organization_id` | `organization_id` | int64 |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `locks` — `GET /locks`

Kisi's doors.

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | int64 |
| `name` | `name` | string |
| `description` | `description` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `place_id` | `place_id` | int64 |
| `floor_id` | `floor_id` | int64 |
| `configured` | `configured` | bool |
| `online` | `online` | bool |
| `geofence_restriction_enabled` | `geofence_restriction_enabled` | bool |
| `geofence_restriction_radius` | `geofence_restriction_radius` | float64 |
| `proximity_restriction_enabled` | `proximity_restriction_enabled` | bool |
| `time_restriction_enabled` | `time_restriction_enabled` | bool |
| `time_restriction_time_zone` | `time_restriction_time_zone` | string |
| `event_date` | derived: UTC date of `created_at` | date32 |

### `events` — `POST /event_sets` + `GET /event_sets/{id}`

| Column | Source | Type |
| --- | --- | --- |
| `uuid` | `uuid` (the retired event `id` is not used) | string |
| `type` | `type` | string |
| `action` | `action` | string |
| `created_at` | `created_at` (window field) | timestamp[us, UTC] |
| `success` | `success` | bool |
| `actor_type` | `actor_type` | string |
| `actor_id` | `actor_id` | int64 |
| `actor_name` | `actor_name` | string |
| `actor_email` | `actor_email` | string |
| `authenticated_by_type` | `authenticated_by_type` | string |
| `authenticated_by_id` | `authenticated_by_id` | int64 |
| `object_type` | `object_type` | string |
| `object_id` | `object_id` | int64 |
| `object_name` | `object_name` | string |
| `organization_id` | `organization_id` | int64 |
| `place_id` | `place_id` | int64 |
| `message` | `message` | string |
| `sequence` | `sequence` | string |
| `error_code` | `error_code` | string |
| `error_message` | `error_message` | string |
| `event_date` | derived: UTC date of `created_at` | date32 |

All four streams use the default `overwrite_partition` write mode keyed on
`event_date`, so window re-extraction overwrites exactly the touched
partitions.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.kisi import KisiConnector

connector = KisiConnector()  # reads BALT_KISI_API_KEY from the environment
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
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` for the four streams
- `connector.py` — implementation (config resolution, transport seam,
  offset scanning, event sets with interval splitting, status polling and
  cursor pages, projection, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_kisi_connector.py`.
