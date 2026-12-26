# AppsFlyer connector

Extracts fixed-schema, window-bounded streams of AppsFlyer campaign
aggregates and install attribution (the Pull API's CSV reports) into Arrow
record batches, so balt pipelines can load attribution data into Iceberg,
Delta, or flat files.

## Endpoints and window mapping

The connector reads two Pull API reports, one per stream:

- **aggregates** —
  `GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5`
  with inclusive `from`/`to` **attribution dates** (`yyyy-mm-dd`) covering
  the window's calendar days and `timezone=UTC`. The boundary day is
  over-fetched server-side, then every row's `Date` (materialized as that
  day's UTC midnight) is re-checked client-side: a row is emitted **iff** it
  lies in the half-open interval `[start, end)`.
- **installs** —
  `GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
  with `from` = `window.start` and `to` = `window.end` rendered
  `yyyy-mm-dd hh:mm:ss` — per the raw-data KB, `from` with a time is
  inclusive and `to` with a time is *up to, but not including*, the shown
  time — so the request itself is the exact half-open interval. Each row's
  `Install Time` is still re-checked against `[start, end)` client-side,
  regardless of how the API interprets the bounds.

`timezone=UTC` is always sent explicitly (never left to the documented
default), and every bound derives solely from the `ExtractWindow` argument —
the connector never reads the wall clock. Operators whose app timezone
differs from UTC align their windows accordingly.

## Integrity gate

AppsFlyer publishes **no checksum** on Pull API responses — a failure body is
plain text (`Limit reached...`) or an HTML error page that would parse as
garbage CSV. Every response therefore passes a structural gate before any
batch can exist:

- non-200 HTTP statuses raise with the status, endpoint, and a
  token-redacted body snippet (401/403 name the rejected token, 404 names
  the app id, 429 names the report-generation quota),
- non-CSV payloads (`Limit reached...`, HTML, plain text, empty) raise
  naming the payload kind before `csv` sees them,
- the CSV header must carry every declared column — a missing label raises
  naming the stream and column (loud schema drift, never silent mis-keying),
- every data row must match the header's column count — a ragged row raises
  naming the row index,
- for `installs`, a row count equal to the requested `maximum_rows=1000000`
  cap is treated as truncation (AppsFlyer: "if a report has exactly the cap,
  assume rows are missing") and raises so the operator narrows the window.

Any gate failure raises with **zero batches** — rows are buffered, sorted,
and only then flushed, so no partial or garbage stream can ever be emitted.
CSV columns the stream does not declare are dropped at parse time and never
widen the output schema; an empty cell in a declared non-nullable column is
a hard error naming the stream and column (never NULL-filled).

## Quotas and LTV restatement

AppsFlyer's report-generation quotas (rate limitations) are strict daily
call budgets. Every extract issues exactly **one request per stream**, so
wide windows multiplied by frequent schedules are the quota risk — size
windows and schedules together, and surface/retry quota errors (HTTP 429 or
a `Limit reached` body) through the orchestrator rather than hammering the
API here.

Aggregate rows are **LTV-based**: the `from`/`to` range is the install
(attribution) date range, so a report re-run later reports more conversions
and revenue for the same past days as late attribution lands. Re-pulling a
matured window is the documented remedy — under
`write_mode="overwrite_partition"` keyed on `event_date`, the refresh
replaces that day's partition with the restated numbers.

## Authentication

Every request carries `Authorization: Bearer <api_token>` with an AppsFlyer
**API V2.0** token, acquired outside the connector. The token never appears
in logs or error messages (URLs and snippets are redacted), and no credential
is ever hardcoded.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `AppsflyerSettings()` (a `pydantic-settings` `BaseSettings` class)
loads these directly from the environment, and each field's description
names its variable:

| Variable                  | Purpose                                                                        | Required                               | Constructor override |
| ------------------------- | ------------------------------------------------------------------------------ | -------------------------------------- | -------------------- |
| `BALT_APPSFYER_APP_ID`    | AppsFlyer app id used as the `{app-id}` path segment of both report endpoints   | Yes — unless `app_id=` is passed       | `app_id`             |
| `BALT_APPSFYER_API_TOKEN` | AppsFlyer API V2.0 token sent as `Authorization: Bearer` on every request       | Yes — unless `api_token=` is passed    | `api_token`          |

Missing required configuration raises a `ValueError` naming the variable.

## Streams

### `aggregates`

From `partners_by_date_report/v5` — one row per attribution date per media
source/campaign.

| Field           | Type                          | Notes                                          |
| --------------- | ----------------------------- | ---------------------------------------------- |
| `date`          | `date32`                      | attribution date (`yyyy-mm-dd`); window column |
| `media_source`  | `string`                      | report label `Media Source (pid)`              |
| `campaign`      | `string`                      | nullable                                       |
| `clicks`        | `int64`                       |                                                |
| `installs`      | `int64`                       |                                                |
| `sessions`      | `int64`                       |                                                |
| `loyal_users`   | `int64`                       |                                                |
| `revenue`       | `float64`                     | report label `Total revenue`                   |
| `event_date`    | `date32`                      | derived: UTC date of `date`                    |

### `installs`

From `installs_report/v5` — one row per install with its attribution touch,
media source, campaign, geo, and device.

| Field                   | Type                          | Notes                                     |
| ----------------------- | ----------------------------- | ----------------------------------------- |
| `install_time`          | `timestamp[us, tz="UTC"]`     | `yyyy-mm-dd hh:mm:ss` UTC; window column  |
| `attributed_touch_type` | `string`                      |                                           |
| `attributed_touch_time` | `timestamp[us, tz="UTC"]`     | nullable                                  |
| `media_source`          | `string`                      |                                           |
| `campaign`              | `string`                      |                                           |
| `adset`                 | `string`                      |                                           |
| `ad`                    | `string`                      | nullable                                  |
| `country_code`          | `string`                      |                                           |
| `region`                | `string`                      |                                           |
| `platform`              | `string`                      |                                           |
| `device_type`           | `string`                      |                                           |
| `os_version`            | `string`                      |                                           |
| `app_version`           | `string`                      |                                           |
| `appsflyer_id`          | `string`                      |                                           |
| `advertising_id`        | `string`                      |                                           |
| `idfa`                  | `string`                      | nullable                                  |
| `customer_user_id`      | `string`                      | nullable                                  |
| `is_retargeting`        | `bool`                        | report cell `TRUE`/`FALSE`                |
| `is_primary_attribution`| `bool`                        | report cell `TRUE`/`FALSE`                |
| `event_date`            | `date32`                      | derived: UTC date of `install_time`       |

The remaining ~70 default report fields (contributor columns, identifiers,
cost, geo detail) are dropped at parse time unless later declared.

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`. Rows are emitted in ascending window
timestamp first, then by the remaining declared columns in declaration order
with NULLs first — CSV line order is never trusted, so an unchanged window
always yields the same sequence of records.

## API reference

- Aggregate Pull API (partners by date):
  https://support.appsflyer.com/hc/en-us/articles/207034346 — report
  parameters, `from`/`to` attribution-date semantics, timezones, and
  report-generation quotas.
- Raw data Pull API:
  https://support.appsflyer.com/hc/en-us/articles/360007530258 —
  `from`/`to` time-frame semantics (inclusive/exclusive), default fields,
  and the `maximum_rows` cap.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.appsflyer import AppsflyerConnector

connector = AppsflyerConnector()  # credentials from BALT_APPSFYER_* env vars
batches = connector.extract(
    "aggregates",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`AppsflyerSettings` config resolution,
  request construction, integrity gate, CSV projection, ordering, error
  translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/appsflyer/spec.md`; unit tests live in
`tests/test_appsflyer_connector.py`.
