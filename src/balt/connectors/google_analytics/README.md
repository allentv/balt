# Google Analytics connector

Extracts fixed-schema, window-bounded Google Analytics 4 metric streams
(daily event counts, session totals, and active/new users) into Arrow record
batches, so balt pipelines can land web analytics next to the rest of their
data in Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the GA4 Data API `runReport` method (the API
version is the single `_API_VERSION` constant in `connector.py`):

```
POST https://analyticsdata.googleapis.com/v1beta/properties/<property_id>:runReport
```

with a JSON body carrying `dateRanges`, `dimensions`, `metrics`, `limit`,
and `offset`. The request is derived solely from the `ExtractWindow` —
never the wall clock:

- `dateRanges[0].startDate` / `endDate` — the UTC calendar dates of
  `window.start` / `window.end`. The API treats **both ends as inclusive**,
  so the query over-fetches at most the two boundary days.
- `dimensions` / `metrics` mirror exactly the fields declared by the
  stream's `StreamSpec` (the requested lists are derived from the declared
  schema; undeclared fields are never requested and never projected).
- a client-side re-check keeps a row only when its `event_date` — the UTC
  midnight of the reported `YYYYMMDD` day — lies in the exact half-open
  `[start, end)` interval, so the query's inclusive bounds never emit the
  window's end day.
- `limit` is fixed at 250,000 rows (the API maximum) and `offset` advances
  by the rows received; the body stays identical except `offset` until the
  response's `rowCount` has been read or a page returns no rows.
- rows are buffered, sorted by (`event_date`, `event_name`) for `events`
  and by `event_date` for the other streams, then emitted in 10,000-row
  batches against exactly `spec.schema`.

Caveats:

- The `date` dimension is evaluated in the **property's time zone**, not
  UTC; the client-side filter interprets each row as UTC midnight, keeping
  the contract UTC-scoped. Align windows to UTC days.
- A row's timestamp is its date's UTC midnight: a window starting mid-day
  excludes that day's row, and a window ending mid-day still includes a day
  whose midnight is inside the window.
- GA4 reporting is mutable — data for recent days can change after
  ingestion. Reruns are deterministic under the idempotency contract;
  reconcile downstream via `overwrite_partition`.

## Authentication

- `Authorization: Bearer <access token>` on every request — the OAuth 2.0
  access token (scope `https://www.googleapis.com/auth/analytics.readonly`)
  is acquired **outside** the connector: token exchange and refresh are not
  part of this package, and credentials are never hardcoded.
- The property id selects the GA4 property in the endpoint path.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `GoogleAnalyticsSettings()` (a `pydantic-settings` `BaseSettings`
class) loads these directly from the environment, and each field's
description names its variable:

| Variable                               | Purpose                                            | Required                             | Constructor override |
| -------------------------------------- | -------------------------------------------------- | ------------------------------------ | -------------------- |
| `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN`   | OAuth 2.0 access token sent as `Authorization: Bearer` | Yes — unless `access_token=` passed | `access_token`       |
| `BALT_GOOGLE_ANALYTICS_PROPERTY_ID`    | GA4 property id in the `runReport` endpoint path   | Yes — unless `property_id=` passed   | `property_id`        |

Missing required configuration raises a `ValueError` naming the variable.

## Streams

### `events`

| Column        | Type     | Source                                   |
| ------------- | -------- | ---------------------------------------- |
| `event_date`  | `date32` | dimension `date` (`YYYYMMDD`); window column |
| `event_name`  | `string` | dimension `eventName`                    |
| `event_count` | `int64`  | metric `eventCount` (string-encoded, converted) |

### `sessions`

| Column              | Type     | Source                                     |
| ------------------- | -------- | ------------------------------------------ |
| `event_date`        | `date32` | dimension `date` (`YYYYMMDD`); window column |
| `sessions`          | `int64`  | metric `sessions` (string-encoded, converted) |
| `screen_page_views` | `int64`  | metric `screenPageViews` (string-encoded, converted) |

### `active_users`

| Column         | Type     | Source                                   |
| -------------- | -------- | ---------------------------------------- |
| `event_date`   | `date32` | dimension `date` (`YYYYMMDD`); window column |
| `active_users` | `int64`  | metric `activeUsers` (string-encoded, converted) |
| `new_users`    | `int64`  | metric `newUsers` (string-encoded, converted) |

Every stream loads with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite exactly the touched
partitions. A declared field absent from a successful response raises an
error naming the stream and field before any batch is emitted;
string-encoded metrics are converted to the declared `int64`.

## API reference

- Request basics — date ranges, pagination (`limit`/`offset`, `rowCount`),
  and response structure:
  https://developers.google.com/analytics/devguides/reporting/data/v1/basics
- `v1beta` `runReport` reference (dimensions, metrics, request body):
  https://developers.google.com/analytics/devguides/reporting/data/v1/rest/v1beta/properties/runReport
- Authentication overview (OAuth 2.0, `analytics.readonly` scope):
  https://developers.google.com/analytics/devguides/reporting/data/v1

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.google_analytics import GoogleAnalyticsConnector

connector = GoogleAnalyticsConnector()  # credentials from BALT_GOOGLE_ANALYTICS_* env vars
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 2, 1, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`GoogleAnalyticsSettings` config
  resolution, transport seam, window → `dateRanges`, pagination, projection,
  ordering, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_google_analytics_connector.py`.
