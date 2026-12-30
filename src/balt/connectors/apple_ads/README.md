# Apple Ads connector

Extracts fixed-schema, window-bounded Apple Ads report streams (daily
campaign and ad group performance) into Arrow record batches, so balt
pipelines can load App Store ad performance into Iceberg, Delta, or flat
files.

## Endpoint and window mapping

The connector reads the Apple Ads Platform API (v1) report endpoints:

```
POST https://api.ads.apple.com/v1/reports/apps/campaigns/query
POST https://api.ads.apple.com/v1/reports/apps/adgroups/query
```

Reports are daily-granularity rows, so the window maps to an **inclusive**
`timeRange` date range plus an exact client-side `[start, end)` filter:

- `timeRange {start, end, timeZone}` — inclusive UTC dates derived from the
  `ExtractWindow` (over-fetching at most one boundary day), split into
  consecutive chunks of at most 90 days because that is the documented cap
  for `DAILY` requests. Bounds come solely from the `ExtractWindow` argument
  — never the wall clock.
- `granularity: "DAILY"` — one granular entry per day; a chunk covering a
  single calendar day **omits** `granularity` entirely (the documented
  one-day shape) and the response's `totalMetrics` become that day's row.
- `fields` — exactly the metric fields declared by the stream schema
  (`impressions`, `taps`, `localSpend`); identifiers come back in every
  row's `metadata` and undeclared response fields are never read.
- `pagination {offset, pageSize: 5000}` — followed until the response's
  reported total is collected or a page returns no rows; `sorting` on the
  entity id keeps page boundaries stable.
- `filters [{field: "campaignId", operator: "EQUALS", value: [...]}]` —
  carried on every ad group query (the API requires this filter there).

Because `timeRange.end` is inclusive on the API side, every returned row's
`event_date` is re-checked client-side: a daily row is emitted **iff** its
`event_date`'s UTC midnight lies in the half-open interval `[start, end)`.
Consequences of daily granularity, stated honestly:

- a window starting after midnight excludes that day's row (no sub-day row
  exists to emit),
- a window ending after midnight includes the day whose midnight is inside
  it (the row carries the whole day's aggregate),
- a fully sub-day window inside one day yields zero rows — no partial-day
  row is ever synthesized.

**Time-zone caveat:** `timeRange.timeZone` defaults to `UTC`, so report days
are UTC days. With `BALT_APPLE_ADS_TIME_ZONE=ORTZ`, `event_date` becomes an
*organization* day while `ExtractWindow` stays UTC-scoped — operators using
`ORTZ` should align windows to their organization's day boundaries.

## Two-pass ad group flow

Ad group reports **require** a `campaignId` filter, so extracting
`ad_groups` runs in two passes per chunk: first the campaigns report for the
same time range with `options.includeRows=["EMPTY_METRICS"]` to enumerate
every campaign id — including campaigns with zero activity, so their ad
groups are not silently missed — then one ad groups query per campaign id,
merging the results. A failure in either pass aborts the extraction with
zero batches.

## Authentication

Every request carries `Authorization: Bearer <access_token>` and
`X-AP-Context: adAccountId=<ad_account_id>`. The OAuth access token is
minted outside the connector via Apple's client-credentials flow (a
self-signed ES256 JWT against `appleid.apple.com`) — token exchange and
refresh are out of scope, and no credential is ever hardcoded.

HTTP uses the standard library (`urllib`) behind an injectable
`transport=` seam — no extra dependency, and tests substitute a fake
transport instead of the network.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `AppleAdsSettings()` (a `pydantic-settings` `BaseSettings` class)
loads these directly from the environment, and each field's description
names its variable:

| Variable                     | Purpose                                                                                            | Required                                   | Constructor override |
| ---------------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------ | -------------------- |
| `BALT_APPLE_ADS_ACCESS_TOKEN`  | Apple Ads Platform API OAuth access token sent as `Authorization: Bearer` on every request      | Yes — unless `access_token=` is passed     | `access_token`       |
| `BALT_APPLE_ADS_AD_ACCOUNT_ID` | Ad account id carried as `X-AP-Context: adAccountId=<id>` on every report request                | Yes — unless `ad_account_id=` is passed    | `ad_account_id`      |
| `BALT_APPLE_ADS_TIME_ZONE`     | Report time zone for `timeRange` day boundaries: `UTC` (default) or the organization time zone `ORTZ` | No — defaults to `UTC`                 | `time_zone`          |

Missing required configuration and an invalid time zone each raise a
`ValueError` naming the variable.

## Streams

### `campaigns`

| Column          | Type    | Source                                    |
| --------------- | ------- | ----------------------------------------- |
| `campaign_id`   | `string` | `metadata.campaignId`                     |
| `campaign_name` | `string` | `metadata.campaignName`                   |
| `event_date`    | `date32` | granular entry's `date` (or the chunk's single day) |
| `impressions`   | `int64`  | metric field                              |
| `taps`          | `int64`  | metric field                              |
| `local_spend`   | `float64` | `localSpend.amount`, a JSON string converted |
| `currency`      | `string` | `localSpend.currency`                     |

### `ad_groups`

| Column          | Type    | Source                                    |
| --------------- | ------- | ----------------------------------------- |
| `ad_group_id`   | `string` | `metadata.adGroupId`                      |
| `ad_group_name` | `string` | `metadata.adGroupName`                    |
| `campaign_id`   | `string` | `metadata.campaignId` (parent campaign)   |
| `event_date`    | `date32` | granular entry's `date` (or the chunk's single day) |
| `impressions`   | `int64`  | metric field                              |
| `taps`          | `int64`  | metric field                              |
| `local_spend`   | `float64` | `localSpend.amount`, a JSON string converted |
| `currency`      | `string` | `localSpend.currency`                     |

Both streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, and rows are emitted in ascending
(`event_date`, entity id) order so reruns are deterministic.

A declared field absent from a successful response raises an error naming
the stream and field before any batch is emitted; a failure on any chunk or
page aborts the extraction with zero batches.

## API reference

- Apple Ads Platform API — Apps campaign reports:
  https://apple-docs.everest.mt/docs/apple-ads-platform-api/get-app-campaign-reports/ —
  request/response shape, `timeRange`, granularity caps, and the
  single-day "omit granularity, read `totalMetrics`" rule.
- Apple Ads Platform API — Apps ad group reports:
  https://apple-docs.everest.mt/docs/apple-ads-platform-api/get-app-ad-group-reports/ —
  the mandatory `campaignId` filter.
- `AppsReportingRequest`: https://developer.apple.com/documentation/apple-ads-platform-api/appsreportingrequest —
  `fields`, `filters`, `sorting`, `pagination`, `options.includeRows`.
- Report row shape: https://developer.apple.com/documentation/apple-ads-platform-api/appscampaignreportrow/
  and metrics vocabulary: https://developer.apple.com/documentation/apple-ads-platform-api/appscampaignmetrics/
  (`impressions`, `taps`, `localSpend {amount, currency}`, `date`).
- Response envelope: https://developer.apple.com/documentation/apple-ads-platform-api/reports/
  (`result`, `pagination`, `error`).
- OAuth (minted outside the connector):
  https://developer.apple.com/documentation/apple_ads/implementing-oauth-for-the-apple-search-ads-api

## Usage

```python
from balt import ExtractWindow
from balt.connectors.apple_ads import AppleAdsConnector

# Credentials from BALT_APPLE_ADS_ACCESS_TOKEN / BALT_APPLE_ADS_AD_ACCOUNT_ID
# (optional BALT_APPLE_ADS_TIME_ZONE, default UTC); constructor arguments win.
connector = AppleAdsConnector()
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
- `connector.py` — implementation (`AppleAdsSettings` config resolution,
  transport seam, window → `timeRange` chunking, two-pass ad groups,
  pagination, projection, ordering, error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_apple_ads_connector.py`, with the contract
gate factory in `tests/contract_cases/apple_ads.py`.
