# Twilio connector

Extracts fixed-schema, window-bounded streams of Twilio account usage
records and message logs into Arrow record batches, so balt pipelines can
load messaging cost and delivery data into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads two Twilio REST API resources under
`https://api.twilio.com/2010-04-01`:

```
GET /2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json
GET /2010-04-01/Accounts/{AccountSid}/Messages.json
```

### `usage_records` — daily usage records

The `Daily` subresource returns one record per usage category per GMT day,
so the window maps to an **inclusive** `StartDate`/`EndDate` day range plus
an exact client-side `[start, end)` filter:

- `StartDate=<start GMT date>` / `EndDate=<end GMT date>` — inclusive
  `YYYY-MM-DD` bounds derived from the `ExtractWindow` (over-fetching at
  most the boundary days),
- `IncludeSubaccounts=false` — scope to the configured account regardless
  of the documented default (`true`),
- `PageSize=1000` with `next_page_uri` pagination until it is `null`.

Every returned row's `start_date` is re-checked client-side: a daily row is
emitted **iff** its `start_date` (materialized as that date's UTC midnight)
lies in the half-open interval `[start, end)`. Consequences of daily
granularity, stated honestly:

- a window starting after midnight excludes that day's record (no sub-day
  row exists to emit),
- a window ending after midnight includes the day whose midnight is inside
  it (the row carries the whole day's aggregate),
- a fully sub-day window inside one day yields zero rows — no partial-day
  row is ever synthesized.

### `messages` — message log

The window maps to the date filters the Messages resource actually
supports, plus an exact client-side filter on the parsed timestamp:

- `DateSent>=<start GMT date>` / `DateSent<=<end GMT date>` — inclusive day
  bounds derived from the `ExtractWindow`,
- `PageSize=1000` with `next_page_uri` pagination until it is `null`,
- each row's `date_sent` (RFC 2822 GMT) is parsed to a UTC instant and the
  message is emitted **iff** `start <= date_sent < end`; messages with a
  null `date_sent` (queued/failed/canceled) are never emitted, because they
  cannot be placed in any window.

**Recorded fact:** Twilio's Messages list exposes **no `DateCreated`
filter** (only `DateSent`, `DateSent<`, `DateSent>` per Twilio's official
OpenAPI spec in [twilio-oai](https://github.com/twilio/twilio-oai)),
so `date_created` is carried as a declared column but does **not** drive
window selection — the window binds to `date_sent`. Do not expect
created-at windowing from this connector.

Bounds come solely from the `ExtractWindow` argument — never the wall
clock. Both streams collect, filter, and sort the whole window before the
first batch exists, so a failure on any page aborts with zero batches, and
rows are emitted in a stable total order (usage records by
(`start_date`, `category`), messages by (`date_sent`, `sid`)) so reruns are
deterministic.

## Authentication

Every request carries HTTP Basic credentials built from the Account SID
(username) and Auth Token (password):
`Authorization: Basic base64(AccountSid:AuthToken)`. The account sid also
appears in every request path. The token is never logged and no credential
is ever hardcoded.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `TwilioSettings()` (a `pydantic-settings` `BaseSettings` class)
loads these directly from the environment, and each field's description
names its variable:

| Variable                   | Purpose                                                                | Required                                | Constructor override |
| -------------------------- | ---------------------------------------------------------------------- | --------------------------------------- | -------------------- |
| `BALT_TWILIO_ACCOUNT_SID`  | Twilio Account SID: HTTP Basic username and the `Accounts/{sid}` path  | Yes — unless `account_sid=` is passed   | `account_sid`        |
| `BALT_TWILIO_AUTH_TOKEN`   | Twilio Auth Token: HTTP Basic password on every request                | Yes — unless `auth_token=` is passed    | `auth_token`         |

Missing required configuration raises a `ValueError` naming the variable.

## Streams

### `usage_records`

| Column        | Type                      | Notes                                          |
| ------------- | ------------------------- | ---------------------------------------------- |
| `category`    | `string`                  | usage category (sort tie-break); mandatory     |
| `description` | `string`                  | nullable                                       |
| `start_date`  | `timestamp[us, tz="UTC"]` | window column: UTC midnight of the GMT day     |
| `end_date`    | `timestamp[us, tz="UTC"]` | UTC midnight of the GMT day                    |
| `count`       | `int64`                   | API returns a JSON string; converted           |
| `price`       | `float64`                 | API returns a decimal string; converted        |
| `price_unit`  | `string`                  |                                                |
| `event_date`  | `date32`                  | derived: UTC date of `start_date`              |

Served by `/2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json`.

### `messages`

| Column         | Type                          | Notes                                        |
| -------------- | ----------------------------- | -------------------------------------------- |
| `sid`          | `string`                      | message sid (sort tie-break); mandatory      |
| `date_created` | `timestamp[us, tz="UTC"]`     | RFC 2822 GMT; declared, but not the window key |
| `date_sent`    | `timestamp[us, tz="UTC"]`     | window column; nullable (null → never emitted) |
| `from`         | `string`                      | mandatory                                    |
| `to`           | `string`                      | mandatory                                    |
| `direction`    | `string`                      | mandatory                                    |
| `status`       | `string`                      | mandatory                                    |
| `body`         | `string`                      | nullable                                     |
| `price`        | `float64`                     | nullable; decimal string converted           |
| `num_segments` | `int64`                       | nullable; JSON string converted              |
| `error_code`   | `int64`                       | nullable                                     |
| `error_message`| `string`                      | nullable                                     |
| `event_date`   | `date32`                      | derived: UTC date of `date_sent`             |

Served by `/2010-04-01/Accounts/{AccountSid}/Messages.json`.

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Responses are projected to
exactly the declared fields — undeclared response fields are dropped, a
declared mandatory field missing from a successful response raises an error
naming the stream and field before any batch is emitted.

## API reference

- Usage Records API: https://www.twilio.com/docs/usage/api/usage-record —
  documents the usage-record list and its subresources (`Daily`,
  `Monthly`, `AllTime`, ...), the `StartDate`/`EndDate` GMT date parameters,
  `IncludeSubaccounts`, `PageSize`, and the record shape.
- Message resource: https://www.twilio.com/docs/messaging/api/message-resource
  — documents the messages list, its `DateSent`/`DateSent<`/`DateSent<=`
  date filters, RFC 2822 `date_created`/`date_sent` response fields, and
  pagination.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.twilio import TwilioConnector

connector = TwilioConnector()  # credentials from BALT_TWILIO_* env vars
batches = connector.extract(
    "usage_records",  # or "messages"
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 3, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (`TwilioSettings` config resolution,
  request construction, pagination, projection, ordering, error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

HTTP uses the standard library (`urllib`) behind an injectable
`transport=` seam — no extra dependency, and tests substitute a fake
transport instead of the network. The behavior contract lives in
`openspec/specs/connectors/twilio/spec.md`; unit tests live in
`tests/test_twilio_connector.py`.
