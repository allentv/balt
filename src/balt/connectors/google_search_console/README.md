# Google Search Console connector

Extracts fixed-schema, window-bounded rows of Google Search Console search
performance data (clicks, impressions, CTR, and position by date, query,
page, country, and device) into Arrow record batches, so balt pipelines can
load search analytics into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the Search Analytics API:

```
POST https://www.googleapis.com/webmasters/v3/sites/{siteUrl}/searchAnalytics/query
```

with the property percent-encoded into the path (`https%3A%2F%2Fwww.example.com%2F`,
`sc-domain%3Aexample.com`). The request always groups by the fixed dimensions
`["date", "query", "page", "country", "device"]` and pages with
`rowLimit=25000` (the API maximum) and `startRow` offsets until a page
returns fewer than `rowLimit` rows.

Window mapping:

- `startDate` is the `America/Los_Angeles` (PT) calendar date of
  `window.start` and `endDate` the PT calendar date of `window.end`; the API
  treats **both endpoints as inclusive** and interprets them in PT.
- Because a PT day starts 7–8 hours after UTC midnight, the connector
  re-enforces the half-open interval client-side: each row's date bucket
  starts at midnight PT, and only rows whose bucket start falls inside
  `[start, end)` are emitted — a bucket starting exactly at `start` is kept,
  a bucket starting exactly at `end` is dropped.
- Bucket-to-window assignment therefore sends every date bucket to exactly
  one window: consecutive windows emit every date exactly once, even across
  the PT/UTC offset.
- All pages of a window are collected before emission and sorted ascending by
  (`event_date`, `query`, `page`, `country`, `device`), neutralizing the
  API's click-descending/arbitrary tie order so reruns are deterministic.

Bounds come solely from the `ExtractWindow` argument — never the wall clock.

## Authentication

OAuth2 bearer token with scope
`https://www.googleapis.com/auth/webmasters.readonly` (or the broader
`https://www.googleapis.com/auth/webmasters`): the connector sends
`Authorization: Bearer <access_token>` on every request. The token comes from
`BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`/`BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`
environment variables or constructor arguments. **OAuth token acquisition and
refresh are explicitly out of scope** — mint and refresh tokens outside the
connector (for example with Google's OAuth tooling) and supply a valid access
token; a fresh token is required whenever it expires.

## Quota and completeness

Google documents for this API (see the API reference links below):

- Search Analytics queries are limited to **1,200 queries per minute (QPM)
  per site and 1,200 QPM per user**, plus short-term (10-minute) and
  long-term (1-day) load quotas; exceeding any of them surfaces as a
  `quotaExceeded` error, which the connector raises with the quota context
  (the orchestrator's retry is idempotent under `overwrite_partition`).
- Query load grows with the date-range span and with grouping by `page` or
  `query` — exactly the fixed grouping this connector uses — so keep windows
  small (daily slices keep requests well under quota).
- The API "is bounded by internal limitations and does not guarantee to
  return all data rows but rather top ones": results arrive sorted by clicks
  descending, and the connector documents this top-rows completeness caveat
  as a source-side limitation rather than something it can repair.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `GoogleSearchConsoleSettings()` (a `pydantic-settings` `BaseSettings`
class) loads these directly from the environment, and each field's
description names its variable:

| Variable                                       | Purpose                                                                                       | Required                            | Constructor override |
| ---------------------------------------------- | --------------------------------------------------------------------------------------------- | ----------------------------------- | -------------------- |
| `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`          | Search Console property to query (`https://www.example.com/` or `sc-domain:example.com`), percent-encoded into the request path | Yes — unless `site_url=` is passed    | `site_url`           |
| `BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`      | OAuth2 access token sent as `Authorization: Bearer <token>` (scope `webmasters.readonly`)     | Yes — unless `access_token=` is passed | `access_token`     |

Missing required configuration raises an error naming the variable.
Credentials are never hardcoded.

## Streams

### `search_analytics`

| Field         | Type      | Notes                                                       |
| ------------- | --------- | ----------------------------------------------------------- |
| `event_date`  | `date32`  | from the `date` dimension: the row's PT calendar date; partition column |
| `query`       | `string`  | nullable                                                    |
| `page`        | `string`  | nullable                                                    |
| `country`     | `string`  | nullable                                                    |
| `device`      | `string`  | nullable                                                    |
| `clicks`      | `float64` | nullable                                                    |
| `impressions` | `float64` | nullable                                                    |
| `ctr`         | `float64` | nullable                                                    |
| `position`    | `float64` | nullable                                                    |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite the same partitions.

Responses are projected to exactly the declared fields:
`responseAggregationType`, `metadata`, and any other undeclared field are
dropped; a declared field absent from every row of a successful response
raises an error naming the stream and field before any batch is emitted,
while a field missing from just one row emits NULL for that row.

## API reference

- Search Analytics query:
  https://developers.google.com/webmaster-tools/v1/searchanalytics/query —
  request body (`startDate`/`endDate`, `dimensions`, `rowLimit`,
  `startRow`), response shape, and ordering semantics.
- Limits:
  https://developers.google.com/webmaster-tools/limits — per-site/per-user
  QPM, short-term and long-term load quotas (`quotaExceeded`), and the
  top-rows completeness caveat.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.google_search_console import GoogleSearchConsoleConnector

connector = GoogleSearchConsoleConnector()  # config from BALT_GOOGLE_SEARCH_CONSOLE_* env vars
batches = connector.extract(
    "search_analytics",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`GoogleSearchConsoleSettings` config
  resolution, request construction, PT window mapping, `startRow`
  pagination, deterministic ordering, error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/google-search-console/spec.md`; unit tests live in
`tests/test_google_search_console_connector.py`.
