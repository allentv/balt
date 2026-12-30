# Mailgun connector

Window-bounded extraction of Mailgun's delivery record: the `events` stream
from the Events API and the `messages` stream from the Messages API, so email
delivery data lands next to the rest of your pipeline under the same
projection, window, and idempotency rules as every other balt source.

## Endpoint and window mapping

| Stream | Endpoint | Window parameters |
| ------ | -------- | ----------------- |
| `events` | `GET {api_base}/v3/{domain}/events` | `begin=<floor(window.start) epoch s>`, `end=<ceil(window.end) epoch s>`, `ascending=yes`, `limit=300` |
| `messages` | `GET {api_base}/v3/{domain}/messages` | same second-padded `begin`/`end`, `limit=100` |

Bounds derive solely from `window.start`/`window.end` (never the wall clock)
and are padded to whole seconds so no in-window record is excluded
server-side. Mailgun treats `begin`/`end` inclusively, so the connector
re-checks every record's fractional `timestamp` against the half-open
interval `[start, end)` client-side — a record timestamped exactly at
`window.end` is never emitted, and an unchanged domain extracts identically
on rerun. Pages are followed via the response's `paging.next` URL, issued
verbatim until it is absent (a repeated URL stops the loop).

## API reference

- Events API: <https://documentation.mailgun.com/docs/mailgun/user-manual/events>
- Messages API: <https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun>

> The Events API is marked deprecated in favor of Mailgun's Logs API, and
> event data is retained for at least 3 days — windows older than retention
> legitimately extract zero rows (a valid empty stream).

## Authentication and configuration

Every request carries HTTP Basic authorization with username `api` and the
private API key as password (Mailgun's documented mechanism), so the key
appears only in the `Authorization` header — never in a URL or query string.
HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `MailgunSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`MailgunSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_MAILGUN_API_KEY` | Private API key, sent as the Basic-auth password for user `api` | Yes, unless `api_key=` is passed | `api_key` |
| `BALT_MAILGUN_DOMAIN` | Sending domain the streams belong to, e.g. `example.com` | Yes, unless `domain=` is passed | `domain` |
| `BALT_MAILGUN_API_BASE` | API base URL; default `https://api.mailgun.net`, EU regions use `https://api.eu.mailgun.net` | No | `api_base` |

## Streams

Both streams are fixed-schema (`schemas.py`), declared up front — the
connector never introspects the API for streams or columns — with
`tz="UTC"` on every timestamp and a derived `event_date` partition column.

### `events`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `event` | `string` | `event` |
| `timestamp` | `timestamp[us, tz=UTC]` | `timestamp` (fractional epoch seconds) |
| `recipient` | `string` | `recipient` |
| `from_address` | `string` | `message.headers.from` |
| `subject` | `string` | `message.headers.subject` |
| `severity` | `string` | `severity` (failures only; NULL elsewhere) |
| `tags` | `string` | `tags`, stored as a compact JSON array |
| `event_date` | `date32` | derived: UTC date of `timestamp` |

### `messages`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `event` | `string` | `event` |
| `timestamp` | `timestamp[us, tz=UTC]` | `timestamp` (fractional epoch seconds) |
| `recipient` | `string` | `recipient` |
| `from_address` | `string` | `message.headers.from` |
| `subject` | `string` | `message.headers.subject` |
| `method` | `string` | `method` |
| `severity` | `string` | `severity` |
| `storage_url` | `string` | `storage.url` (carried, never fetched) |
| `event_date` | `date32` | derived: UTC date of `timestamp` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Records are emitted ordered by
`(timestamp, id)` ascending regardless of page arrival order, so an
unchanged window yields byte-identical batches.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.mailgun import MailgunConnector

connector = MailgunConnector()  # or api_key=..., domain=..., api_base=...
batches = connector.extract(
    "events",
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
- `connector.py` — implementation (settings resolution, transport seam,
  window → query, pagination, projection, ordering, errors)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_mailgun_connector.py`.
