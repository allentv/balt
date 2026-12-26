# Facebook Ads connector

Extracts fixed-schema, window-bounded streams of Facebook Ads daily insights
(campaign and ad performance) into Arrow record batches, so balt pipelines can
load ad performance into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the Marketing API insights edge:

```
GET https://graph.facebook.com/v27.0/act_<ad_account_id>/insights
```

Insights are daily-granularity rows, so the window maps to an **inclusive**
`time_ranges` date range plus an exact client-side `[start, end)` filter:

- `time_ranges=[{"since": "<start UTC date>", "until": "<end UTC date>"}]` —
  inclusive `since`/`until` dates derived from the `ExtractWindow` (over-
  fetching at most one boundary day),
- `time_increment=1` — one row per day,
- `level=campaign` / `level=ad` — row granularity, fixed per stream,
- `fields=<declared projection>` — exactly the fields declared by the stream
  schema (never `SELECT *`; undeclared response fields are dropped),
- `limit=100` with `paging.next` pagination until the response omits it.

Bounds come solely from the `ExtractWindow` argument — never the wall clock.
Because `until` is inclusive on the API side, every returned row's
`date_start` is re-checked client-side: a daily row is emitted **iff** its
`date_start` (materialized as that date's UTC midnight) lies in the half-open
interval `[start, end)`. Consequences of daily granularity, stated honestly:

- a window starting after midnight excludes that day's row (no sub-day row
  exists to emit),
- a window ending after midnight includes the day whose midnight is inside it
  (the row carries the whole day's aggregate),
- a fully sub-day window inside one day yields zero rows — no partial-day row
  is ever synthesized.

**Account time-zone caveat:** `date_start` is a day in the *ad account's* time
zone, while the connector's window contract is UTC-scoped on that declared
timestamp. Operators whose account days should drive loads align windows to
those days.

## Authentication

Every request carries `Authorization: Bearer <access_token>`. The OAuth
access token (a system-user token or long-lived user token) is acquired
outside the connector — token exchange and refresh are out of scope — and
supplied through the constructor or the environment. No credential is ever
hardcoded.

## Environment variables

Configuration resolves constructor argument first, environment variable second.
`FacebookAdsSettings()` (a `pydantic-settings` `BaseSettings` class) loads
these directly from the environment, and each field's description names its
variable:

| Variable                         | Purpose                                                                                     | Required                                | Constructor override |
| -------------------------------- | ------------------------------------------------------------------------------------------- | --------------------------------------- | -------------------- |
| `BALT_FACEBOOK_ACCESS_TOKEN`     | Meta Marketing API OAuth access token sent as `Authorization: Bearer` on every request      | Yes — unless `access_token=` is passed  | `access_token`       |
| `BALT_FACEBOOK_AD_ACCOUNT_ID`    | Ad account id used as `act_<id>` in the insights path, with or without the `act_` prefix    | Yes — unless `ad_account_id=` is passed | `ad_account_id`      |

Missing required configuration raises a `ValueError` naming the variable.
Credentials are never hardcoded.

## Streams

### `campaigns`

| Field           | Type                          | Notes                                        |
| --------------- | ----------------------------- | -------------------------------------------- |
| `campaign_id`   | `string`                      | entity id (sort tie-break)                   |
| `campaign_name` | `string`                      |                                              |
| `date_start`    | `timestamp[us, tz="UTC"]`     | window column: UTC midnight of the day       |
| `impressions`   | `int64`                       | API returns a JSON string; converted         |
| `clicks`        | `int64`                       | API returns a JSON string; converted         |
| `spend`         | `float64`                     | API returns a JSON string; converted         |
| `event_date`    | `date32`                      | derived: UTC date of `date_start`            |

Requested with `level=campaign`.

### `ads`

| Field           | Type                          | Notes                                        |
| --------------- | ----------------------------- | -------------------------------------------- |
| `ad_id`         | `string`                      | entity id (sort tie-break)                   |
| `ad_name`       | `string`                      |                                              |
| `campaign_id`   | `string`                      | parent campaign                              |
| `date_start`    | `timestamp[us, tz="UTC"]`     | window column: UTC midnight of the day       |
| `impressions`   | `int64`                       | API returns a JSON string; converted         |
| `clicks`        | `int64`                       | API returns a JSON string; converted         |
| `spend`         | `float64`                     | API returns a JSON string; converted         |
| `event_date`    | `date32`                      | derived: UTC date of `date_start`            |

Requested with `level=ad`.

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, and rows are emitted in ascending
(`date_start`, entity id) order so reruns are deterministic.

A declared field absent from a successful response raises an error naming the
stream and field before any batch is emitted; a failure on any page aborts the
extraction with zero batches.

## API reference

- Ads Insights API: https://developers.facebook.com/docs/marketing-api/insights/ —
  documents the insights edge (`GET /<object-id>/insights`), its parameters
  (`level`, `time_ranges`, `time_increment`, `fields`, `limit`), the daily
  `date_start` rows, and `paging.next` pagination.
- Graph API changelog: https://developers.facebook.com/docs/graph-api/changelog —
  version history for the Graph API (the connector pins `v27.0`, the current
  version).

## Usage

```python
from balt import ExtractWindow
from balt.connectors.facebook_ads import FacebookAdsConnector

connector = FacebookAdsConnector()  # credentials from BALT_FACEBOOK_* env vars
batches = connector.extract(
    "campaigns",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`FacebookAdsSettings` config resolution,
  request construction, pagination, projection, ordering, error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/facebook-ads/spec.md`; unit tests live in
`tests/test_facebook_ads_connector.py`.
