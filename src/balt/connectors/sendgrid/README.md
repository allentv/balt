# SendGrid connector

Window-bounded extraction from the SendGrid v3 API: the Email Activity
**messages** stream, daily global **stats**, and **bounces** suppression
records, projected onto fixed declared schemas so balt pipelines can load
email activity, daily statistics, and bounce suppressions into Iceberg,
Delta, or flat files. Requests never touch the wall clock — every bound
derives from `ExtractWindow` — and every record is re-checked against the
half-open `[start, end)` interval client-side, so reruns of an unchanged
account are byte-identical.

## Endpoint and window mapping

| Stream | Endpoint | Window mapping |
| ------ | -------- | -------------- |
| `messages` | `GET /v3/messages` | `query=last_event_time BETWEEN TIMESTAMP "<start>" AND TIMESTAMP "<end>"` (URL-encoded, `limit=1000`). The endpoint has **no offset/cursor pagination**, so any query returning exactly `limit` rows is recursively bisected in time until every sub-range fits; leaves apply the exact half-open `[start, end)` filter on `last_event_time`, with the split instant exclusive on the left and inclusive on the right so no record is dropped or duplicated. A full page at a single-millisecond sub-range raises instead of truncating. |
| `stats` | `GET /v3/stats` | `aggregated_by=day&start_date=<UTC date of start>&end_date=<UTC date of end>`; one row per UTC day, whose window timestamp is `date` at 00:00 UTC. A row is kept iff that midnight lies in `[start, end)`, so day-aligned windows map 1:1 to rows and a sub-day window keeps exactly the midnights it contains. Metric columns flatten from the row's `stats[0].metrics`. |
| `bounces` | `GET /v3/suppression/bounces` | Inclusive `start_time`/`end_time` epoch seconds (`floor(start)`/`ceil(end)`, padded to cover the window), `limit=500` with `offset` pagination until a short page. The API's bounds are inclusive at both ends, so each row's `created` is re-checked against `[start, end)` client-side. |

Bounds are derived solely from `ExtractWindow`; the connector never reads
`datetime.now()` to decide what to fetch, so historical windows extract
exactly their own records on any later day.

## API reference

- Messages (Email Activity): <https://www.twilio.com/docs/sendgrid/api-reference/email-activity/filter-all-messages>
- Global statistics: <https://www.twilio.com/docs/sendgrid/api-reference/stats/retrieve-global-email-statistics>
- Bounces (suppressions): <https://www.twilio.com/docs/sendgrid/api-reference/bounces-api/retrieve-all-bounces>

## Authentication and configuration

Every request carries `Authorization: Bearer <BALT_SENDGRID_API_KEY>`; the
key is never placed in a URL. The **Email Activity feature must be enabled**
on the account for `/v3/messages` — without it SendGrid answers `403` and
the connector raises an error naming the status, the endpoint, and the API's
`errors[]` body instead of degrading to another stream.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `SendGridSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`SendGridSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_SENDGRID_API_KEY` | API key sent as `Authorization: Bearer …` | Yes, unless `api_key=` is passed | `api_key` |
| `BALT_SENDGRID_BASE_URL` | API base URL; default `https://api.sendgrid.com`, EU accounts use `https://api.eu.sendgrid.com` | No | `base_url` |

## Streams

### `messages`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `msg_id` | `string` | `msg_id` |
| `from_email` | `string` | `from_email` |
| `to_email` | `string` | `to_email` |
| `subject` | `string` | `subject` |
| `status` | `string` | `status` |
| `opens_count` | `int64` | `opens_count` |
| `clicks_count` | `int64` | `clicks_count` |
| `last_event_time` | `timestamp[us, tz=UTC]` | window column (ISO 8601) |
| `event_date` | `date32` | derived: UTC date of `last_event_time` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, ordered by `(last_event_time, msg_id)`.

### `stats`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `date` | `date32` | `date` (window column, `YYYY-MM-DD` → UTC midnight) |
| `requests`, `processed`, `delivered`, `opens`, `unique_opens`, `clicks`, `unique_clicks`, `bounces`, `blocks`, `deferred`, `invalid_emails`, `spam_reports`, `unsubscribes` | `int64` each | flattened from `stats[0].metrics` |

Load shape: `write_mode="overwrite_partition"` keyed on `partition_by=("date",)`,
ordered by `date`.

### `bounces`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `email` | `string` | `email` |
| `reason` | `string` | `reason` |
| `status` | `string` | `status` |
| `created` | `timestamp[us, tz=UTC]` | window column (epoch seconds) |
| `event_date` | `date32` | derived: UTC date of `created` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, ordered by `(created, email)`.

Projection is strict: undeclared response fields are dropped, a declared
column absent from every record of a successful response raises with zero
batches emitted (never NULL-filled), and record-level sparsity (for example
a message without a `subject`) emits NULL. Windows older than the account's
retention (Email Activity retention plans, 13-month category stats)
legitimately extract zero rows — a valid empty stream.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.sendgrid import SendGridConnector

connector = SendGridConnector()  # or api_key=..., base_url=...
batches = connector.extract(
    "messages",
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
  window → query, time-slicing, pagination, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_sendgrid_connector.py`.
