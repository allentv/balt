# Zendesk connector

Window-bounded extraction of Zendesk support data — two fixed streams,
`tickets` and `users`, served by Zendesk's cursor-based Incremental Exports
API. No optional extra is required: HTTP comes from the Python standard
library (`urllib`), so `pip install balt-etl` is enough and tests inject a
fake transport instead of the network.

## Endpoint and window mapping

Each stream maps to one incremental cursor export:

```
GET {base_url}/api/v2/incremental/{stream}/cursor.json
```

- The initial request carries `start_time`, the floor of `window.start` in
  epoch seconds — derived only from `ExtractWindow`, never from the wall
  clock.
- The export has no end parameter, so every record's `updated_at` is
  re-checked client-side against the exact half-open `[start, end)` interval:
  a record updated at `window.start` is emitted, a record updated at
  `window.end` is not.
- Exports arrive in update-time order, so extraction stops at the first
  record whose `updated_at >= window.end` without requesting another page.
- Every follow-up page is fetched with `cursor=<after_cursor>` from the
  previous response — never a fresh `start_time`, which would restart the
  stream — and pagination ends when the API reports `end_of_stream: true`.
- Records are deduplicated by `id` (incremental pages can repeat a record
  across a shared timestamp) and emitted ordered by `(updated_at, id)`
  ascending, so re-extracting an unchanged window yields identical batches.

### One-minute exclusion window

Zendesk exports never include the most recent minute of updates, and the
initial `start_time` must be more than one minute in the past. balt windows
are expected to be historical — UTC-day aligned by the orchestrator — so both
constraints hold automatically; the connector never reads the current time to
enforce them.

## Authentication and configuration

Requests authenticate with HTTP Basic using the API user's email and API
token as `"<email>/token:<api_token>"` (base64-encoded on the wire). Create
a token in the Zendesk admin UI under **Admin Center → Apps and integrations →
APIs → Zendesk API → Add API token**; OAuth tokens are not implemented.

Configuration comes from constructor arguments or the environment (see the
table below) — never hardcoded. HTTP uses the standard library behind an
injectable `transport=` seam, so no extra dependency is needed and tests never
touch the network.

## Environment variables

Environment loading goes through `ZendeskSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`ZendeskSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_ZENDESK_BASE_URL` | Zendesk instance base URL, e.g. `https://<subdomain>.zendesk.com` | Yes, unless `base_url=` is passed | `base_url` |
| `BALT_ZENDESK_EMAIL` | Email address of the Zendesk API user whose token authenticates requests | Yes, unless `email=` is passed | `email` |
| `BALT_ZENDESK_API_TOKEN` | Zendesk API token sent as HTTP Basic `<email>/token:<token>` | Yes, unless `api_token=` is passed | `api_token` |

## Streams

Both streams are declared as module-level `StreamSpec` constants in
`schemas.py` (never introspected from the instance), keyed on `event_date`
(the UTC date of `updated_at`).

### `tickets`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `int64` | ticket id (primary key) |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` |
| `updated_at` | `timestamp[us, tz=UTC]` | `updated_at` (window field) |
| `status` | `string` | `status` |
| `priority` | `string` (nullable) | `priority` |
| `subject` | `string` (nullable) | `subject` |
| `assignee_id` | `int64` (nullable) | `assignee_id` |
| `requester_id` | `int64` (nullable) | `requester_id` |
| `event_date` | `date32` | derived: UTC date of `updated_at` |

### `users`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `int64` | user id (primary key) |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` |
| `updated_at` | `timestamp[us, tz=UTC]` | `updated_at` (window field) |
| `name` | `string` | `name` |
| `email` | `string` (nullable) | `email` |
| `role` | `string` | `role` |
| `active` | `bool` (nullable) | `active` |
| `event_date` | `date32` | derived: UTC date of `updated_at` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Undeclared response fields
(urls, `custom_fields`, `tags`, `via`, …) are dropped; a declared field
absent from a successful response raises before any batch is emitted.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.zendesk import ZendeskConnector

connector = ZendeskConnector()  # or base_url=..., email=..., api_token=...
batches = connector.extract(
    "tickets",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## API reference

- [Incremental Exports API (cursor mode)](https://developer.zendesk.com/api-reference/ticketing/ticket-management/incremental_exports/)
- [Using the Incremental Export API](https://developer.zendesk.com/documentation/api-basics/working-with-data/using-the-incremental-export-api/)
- [Authentication](https://developer.zendesk.com/documentation/api-basics/authentication/)
- [Tickets](https://developer.zendesk.com/api-reference/ticketing/tickets/tickets/)
- [Users](https://developer.zendesk.com/api-reference/ticketing/users/users/)

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  cursor pagination, boundary filtering, dedupe/order, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_zendesk_connector.py`; the contract-case
module is `tests/contract_cases/zendesk.py`.
