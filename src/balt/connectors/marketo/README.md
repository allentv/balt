# Marketo connector

Extracts fixed-schema, window-bounded `activities` and `leads` streams from
Marketo Engage through the asynchronous Bulk Extract APIs into Arrow record
batches, so balt pipelines can land marketing history in Iceberg, Delta, or
flat files.

## Install

No extra dependency: HTTP is the standard library (`urllib`) behind an
injectable `transport=` seam and CSV parsing is core `pyarrow`. An optional
extra is **not** required for this connector.

## Endpoints and window mapping

Marketo exposes activity and lead history only through the four-step Bulk
Extract job lifecycle, driven once per window segment:

```
POST {base_url}/bulk/v1/{activities|leads}/export/create.json   # DateRange filter
POST {base_url}/bulk/v1/{...}/export/{exportId}/enqueue.json   # a Created job never runs without this
GET  {base_url}/bulk/v1/{...}/export/{exportId}/status.json    # poll every 60s until Completed
GET  {base_url}/bulk/v1/{...}/export/{exportId}/file.json      # CSV download
```

Bounds derive solely from the `ExtractWindow` — never the wall clock:

- `activities` is bound server-side by the required `filter.createdAt`
  `DateRange` (the API's only date filter) and records are windowed client-side
  on `activityDate`.
- `leads` is bound by one allowlisted date filter chosen by the constructor
  `date_field` argument: `updatedAt` (default — the usual incremental key) or
  `createdAt`.
- `start` is floored and `end` ceiled to whole seconds, formatted ISO-8601
  without milliseconds (the documented literal precision), so the server can
  only over-select; every parsed timestamp is then re-checked against the
  exact half-open `[start, end)` interval, so a record at exactly `start` is
  kept and a record at exactly `end` is dropped.
- A single job's `DateRange` covers **31 days or fewer**, so a wider window is
  split into gap-free sequential sub-window jobs (one job in flight at a time,
  keeping the shared 10-job queue / 2-processing limits satisfied); records
  returned by more than one sub-window are deduplicated by the stream's
  primary key before the window filter, so a boundary record emits exactly
  once.

Jobs are never partially emitted: a `Failed` job or one that does not complete
within the job timeout raises naming the export job, and every parse/projection
failure raises before the first batch.

## API reference

- [Bulk Activity Extract](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-activity-extract)
- [Bulk Lead Extract](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-lead-extract)
- [Bulk Extract (jobs, queue, status, downloads)](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-extract)
- [Authentication (identity/oauth/token)](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/authentication)

## Authentication and configuration

Every request sends `Authorization: Bearer <access_token>`. The connector
**does not** acquire or refresh tokens: mint a 24-hour OAuth 2.0 token outside
the connector with the client-credentials grant against
`https://<munchkin-id>.mktorest.com/identity/oauth/token` and pass it in.

## Environment variables

Environment loading goes through `MarketoSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`MarketoSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable                       | Purpose                                  | Required                             | Constructor override |
| ------------------------------ | ---------------------------------------- | ------------------------------------ | -------------------- |
| `BALT_MARKETO_BASE_URL`        | Instance identity host, e.g. `https://munchkin-1000.mktorest.com` | Yes, unless `base_url=` is passed    | `base_url`           |
| `BALT_MARKETO_ACCESS_TOKEN`    | Pre-minted OAuth 2.0 bearer token        | Yes, unless `access_token=` is passed | `access_token`       |

## Streams

Both streams are fixed module-level `StreamSpec` constants — never
introspected from the instance. Export-file columns beyond the declared set
are dropped; a declared column missing from a downloaded file raises naming
the stream and column with zero batches.

### `activities`

| Column                    | Type                              | Source field    |
| ------------------------- | --------------------------------- | --------------- |
| `marketoGUID`             | `string` (primary key)            | `marketoGUID`   |
| `leadId`                  | `int64`                           | `leadId`        |
| `activityDate`            | `timestamp[us, tz=UTC]` (window column) | `activityDate` |
| `activityTypeId`          | `int64`                           | `activityTypeId`|
| `campaignId`              | `int64` (nullable)                | `campaignId`    |
| `primaryAttributeValueId` | `int64` (nullable)                | `primaryAttributeValueId` |
| `primaryAttributeValue`   | `string` (nullable)               | `primaryAttributeValue` |
| `attributes`              | `string` (nullable)               | `attributes`    |
| `event_date`              | `date32`                          | derived: UTC date of `activityDate` |

### `leads`

| Column      | Type                                     | Source field |
| ----------- | ---------------------------------------- | ------------ |
| `id`        | `int64` (primary key)                    | `id`         |
| `email`     | `string`                                 | `email`      |
| `firstName` | `string`                                 | `firstName`  |
| `lastName`  | `string`                                 | `lastName`   |
| `createdAt` | `timestamp[us, tz=UTC]`                  | `createdAt`  |
| `updatedAt` | `timestamp[us, tz=UTC]` (window column when `date_field="updatedAt"`) | `updatedAt` |
| `event_date`| `date32`                                 | derived: UTC date of the configured `date_field` |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Records are emitted ordered by
`(window date field, primary key)` ascending in batches of 10,000, so
re-extracting an unchanged window is deterministic. Marketo's literal `null`
parses as NULL while a quoted `"null"` stays the string `"null"`.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.marketo import MarketoConnector

connector = MarketoConnector()  # or base_url=..., access_token=...
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)
activity_batches = connector.extract("activities", window)
lead_batches = connector.extract("leads", window)  # filter/date on updatedAt
# ... or choose the leads filter/derivation date with:
# MarketoConnector(date_field="createdAt")
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings, transport, window splitting, job
  state machine, CSV parsing, drift validation, ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_marketo_connector.py`.
