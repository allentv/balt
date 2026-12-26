# OneSignal connector

Extracts fixed-schema, window-bounded device inventory and message history
from the OneSignal REST API into Arrow record batches, so balt pipelines can
load push subscriptions and notification history into Iceberg, Delta, or flat
files.

## Endpoints

`OnesignalConnector` talks to two OneSignal REST API endpoints
(`https://api.onesignal.com`):

### Devices — asynchronous CSV export

```
POST https://api.onesignal.com/players/csv_export?app_id={app_id}
```

The submission carries an empty JSON body and answers with `csv_file_url`.
The connector then polls that URL while it answers `404 NoSuchKey` (the gzip
CSV is still generating), downloads the gzip file when it is ready, and
parses its header-labeled rows with `csv.DictReader`. The export is
server-side unfiltered: without a segment it contains every subscription,
subscribed and unsubscribed alike.

### Notifications — view messages with time-offset pagination

```
GET https://api.onesignal.com/notifications?app_id={app_id}&limit=50&time_offset={cursor}
```

Pages carry up to 50 messages in ascending `send_after` order when
`time_offset` is present. The seed cursor is `window.start` minus one
millisecond rendered as ISO 8601 — the API documents that `time_offset`
excludes messages matching the seed timestamp exactly, so seeding just below
`start` re-includes a message whose `send_after` equals `window.start`.
Subsequent pages follow the opaque `next_time_offset` cursor verbatim (never
decoded), and no `offset` parameter is ever sent (`time_offset` cannot be
combined with it).

## Window mapping

Bounds come straight from the `ExtractWindow` — never from the wall clock
(wall time only paces export polling):

| Stream | Window value | Where it applies | Semantics |
| --- | --- | --- | --- |
| `devices` | `[start, end)` on `created_at` | client-side filter over the full export (the export API has no created_at filter) | inclusive start, exclusive end |
| `notifications` | `start` minus 1 ms as `time_offset` seed | server-side ascending `send_after` cursor | seed sits below the inclusive start |
| `notifications` | first message with `send_after >= end` | early stop of the cursor walk | later pages only grow |
| `notifications` | `[start, end)` on `send_after` | client-side re-check of every kept row | inclusive start, exclusive end |

`created_at` is immutable, so rerunning an unchanged window is idempotent;
windowing is deliberately **not** done on `last_active`, which mutates on
every session and would let rows retroactively leave old windows.
Rows are buffered before emission, sorted by the window timestamp ascending
then by id (NULLs first), and flushed in batches of 10,000 — a failed
request, a failed export job, a malformed CSV row, or schema drift aborts
with zero batches.

## Operational constraints

- **One CSV export per OneSignal account.** A concurrent export (yours or
  the dashboard's) answers `400` and the error names the condition; the
  orchestrator's retry policy applies.
- **Generation runs at roughly 2,000 records/second** — a large inventory
  takes minutes per `devices` extract (the poll deadline is generous).
- **Export files expire 3 days after generation**; the connector downloads
  immediately after polling reports ready.
- **`403` means exports are disabled** for the account (plan limits); the
  error names that condition.
- **API-sent messages are retained for 30 days**; dashboard-sent messages
  for the app's lifetime. Windows older than the API-sent retention
  legitimately return zero rows (a source limit, not an error).
- **Journey messages are never returned** by the view-messages API, so
  `notifications` never contains them.

## Authentication

- Constructor: `OnesignalConnector(app_id=..., rest_api_key=...)`
- Environment: `BALT_ONESIGNAL_APP_ID` and `BALT_ONESIGNAL_REST_API_KEY` —
  used when the constructor omits the matching argument; an explicit
  constructor value overrides the environment. Missing configuration raises
  an error naming the `BALT_...` variable.
- Both endpoints send `Authorization: Key <REST API key>`; the key is never
  sent to the export file URL and is never echoed in logs or error messages.
- Settings class: `OnesignalSettings` (a `pydantic-settings` `BaseSettings`
  subclass) loads the same configuration directly from the environment;
  every field description names its exact variable.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_ONESIGNAL_APP_ID` | OneSignal app id sent as the `app_id` query parameter on both endpoints | Yes, unless passed to the constructor | `OnesignalConnector(app_id=...)` — an explicit constructor value wins over the environment |
| `BALT_ONESIGNAL_REST_API_KEY` | OneSignal REST API key sent as `Authorization: Key <key>` on every request to api.onesignal.com | Yes, unless passed to the constructor | `OnesignalConnector(rest_api_key=...)` — an explicit constructor value wins over the environment |

`OnesignalSettings()` reads this table's variables directly from the
environment with no other arguments, and missing configuration raises an
error naming the variable.

## Streams

Two fixed `StreamSpec`s are declared in `schemas.py`; `streams()` returns
both, an unknown stream name raises listing the configured names, and every
timestamp field is `tz="UTC"`. Both streams default to
`write_mode="overwrite_partition"` keyed on the derived `event_date`, so
windowed reruns and backfills stay idempotent.

### `devices`

Projected by column label from the export CSV header; undeclared CSV columns
are dropped, a declared column missing from the header raises naming the
stream and column with zero batches.

| Column | Type | Notes |
| --- | --- | --- |
| `id` | `string` | subscription id (non-nullable) |
| `identifier` | `string` | push token/email/phone depending on device type (nullable) |
| `device_type` | `int32` | OneSignal device type code |
| `device_model`, `device_os`, `language` | `string` | nullable device attributes |
| `session_count`, `playtime` | `int64` | nullable counters |
| `last_active` | `timestamp[us, tz="UTC"]` | parsed from CSV epoch seconds (nullable) |
| `created_at` | `timestamp[us, tz="UTC"]` | window key, parsed from CSV epoch seconds (non-nullable) |
| `event_date` | `date32` | UTC date of `created_at`; partition column |
| `tags` | `string` | the CSV's JSON-encoded tag map, carried as declared |
| `invalid_identifier` | `bool` | CSV `t`/`f` (nullable) |

### `notifications`

Projected by field name from the JSON message objects; undeclared message
fields (images, segmentation, delivery stats, deep links) are dropped, and a
declared field missing from a message object raises naming the stream and
field with zero batches.

| Column | Type | Notes |
| --- | --- | --- |
| `id` | `string` | message id (non-nullable) |
| `name` | `string` | campaign name (nullable) |
| `title` | `string` | from `headings.en` (nullable) |
| `body` | `string` | from `contents.en` (nullable) |
| `send_after` | `timestamp[us, tz="UTC"]` | window key, ISO 8601 → UTC (non-nullable) |
| `event_date` | `date32` | UTC date of `send_after`; partition column |
| `queued_at` | `timestamp[us, tz="UTC"]` | ISO 8601 → UTC (nullable) |
| `successful`, `failed`, `errored`, `clicked` | `int64` | delivery counters (nullable) |

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.onesignal import OnesignalConnector

connector = OnesignalConnector()  # or pass app_id=.../rest_api_key=...
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
)
for batch in connector.extract("devices", window):
    print(batch.num_rows)
for batch in connector.extract("notifications", window):
    print(batch.num_rows)
```

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network);
export polling accepts an injectable `sleeper=` so tests never sleep.

## API reference

- [`Export subscriptions CSV`](https://documentation.onesignal.com/reference/csv-export)
  — the export endpoint's request/response, default CSV columns, generation
  rate, and file expiry.
- [`View messages`](https://documentation.onesignal.com/reference/view-messages)
  — the messages endpoint's `time_offset` pagination, sort order, and
  retention rules.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schemas and the declared CSV column list
- `connector.py` — implementation (config resolution, export lifecycle,
  cursor pagination, projection, boundary filtering, ordering, batching,
  error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lands in
`openspec/specs/connectors/onesignal/spec.md` after the change is archived;
unit tests live in `tests/test_onesignal_connector.py`.
