# X Ads connector

Extracts fixed-schema, window-bounded hourly performance streams for X (Twitter)
ad campaigns and promoted tweets into Arrow record batches, so balt pipelines can
load ad performance into Iceberg, Delta, or flat files.

## Endpoint and window mapping

Both streams come from the single **synchronous** analytics endpoint:

```
GET https://ads-api.x.com/12/stats/accounts/{account_id}
```

- `start_time`/`end_time` are ISO 8601 **whole hours** with an **exclusive**
  `end_time` — the connector floors `start` and ceils `end` to whole hours purely
  from the `ExtractWindow` argument (never the wall clock).
- Every parsed bucket is additionally re-checked client-side against the exact
  half-open window: a bucket is emitted only when
  `start <= bucket_start < end`, so the outward snapping never leaks into the
  contract.
- The endpoint rejects ranges longer than **7 days**. Windows longer than the cap
  are tiled into consecutive ≤7-day sub-windows that jointly cover `[start, end)`
  without overlap; requests run in chronological order and rows concatenate into
  one deterministic stream.
- Entity ids are discovered per extract through
  `GET .../stats/accounts/{account_id}/active_entities` for the same window, sorted
  ascending, and requested in chunks of at most **20** ids per stats request (the
  documented `entity_ids` cap). No active entities → zero stats requests and a
  valid zero-row stream.
- `granularity=HOUR` is fixed: hourly buckets map exactly onto `[start, end)`
  (including sub-day windows) and — unlike `DAY` — require no midnight alignment
  in the account's time zone, so the connector never needs to know that zone.
- Requests carry `metric_groups=ENGAGEMENT,BILLING` and `placement=ALL_ON_TWITTER`
  (other groups/placements are out of scope for these streams).

## Authentication

Auth is `Authorization: Bearer <access token>` (an OAuth 2.0 user-context token
obtained **outside** the connector). Credentials are resolved per extraction
through the `pydantic-settings` class `XAdsSettings`: constructor arguments
override the environment, and a missing value raises an error naming the
environment variable. No credential is ever hardcoded.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_X_ADS_ACCESS_TOKEN` | X Ads OAuth 2.0 access token used as the Bearer token | Yes, unless passed to the constructor | `XAdsConnector(access_token=...)` |
| `BALT_X_ADS_ACCOUNT_ID` | X Ads account id placed in the stats endpoint path | Yes, unless passed to the constructor | `XAdsConnector(account_id=...)` |

## Streams

Each stream declares a fixed `pa.Schema` (all timestamps are
`timestamp[us, tz="UTC"]`), derives `event_date` (the UTC date of the bucket
start) as its partition column, and uses the default `overwrite_partition`
write mode.

### `campaigns` — `entity=CAMPAIGN`

| Column | Type | Source |
| --- | --- | --- |
| `entity_id` | string | `data[].id` (campaign id) |
| `bucket_start` | timestamp[us, UTC] | computed from each sub-window's `start_time` (hourly) |
| `event_date` | date32 | derived (UTC date of `bucket_start`) |
| `impressions` | int64 (nullable) | `metrics["impressions"]` |
| `clicks` | int64 (nullable) | `metrics["clicks"]` |
| `engagements` | int64 (nullable) | `metrics["engagements"]` |
| `billed_charge_local_micro` | int64 (nullable) | `metrics["billed_charge_local_micro"]` (micros, never float money) |

### `promoted_tweets` — `entity=PROMOTED_TWEET`

Same columns and types as `campaigns`; the X Ads entity enum has no bare `TWEET`
value, so promoted-tweet performance uses `PROMOTED_TWEET`.

Undeclared response metrics (`video_*`, conversion groups, `data[]`/`id_data[]`
extras) are dropped and never appear in the output. A declared metric key
missing from a successful response raises an error naming the stream and field
before any batch is emitted; a null metric value emits NULL (the API's "did not
serve" signal — never a fabricated zero). Metric arrays must align to the
requested hourly buckets; a misaligned array raises instead of shifting
timestamps. Rows are ordered by `(entity_id, bucket_start)` and emitted in
10,000-row batches.

## API reference

- [X Ads analytics (synchronous stats endpoint)](https://docs.x.com/x-ads-api/analytics)
- [X Ads API overview](https://docs.x.com/x-ads-api)

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.x_ads import XAdsConnector

connector = XAdsConnector()  # reads BALT_X_ADS_ACCESS_TOKEN/BALT_X_ADS_ACCOUNT_ID
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=timezone.utc),
    end=datetime(2026, 1, 8, tzinfo=timezone.utc),  # >7 days: tiled into ≤7-day requests
)
for batch in connector.extract("campaigns", window):
    ...  # pa.RecordBatch matching the stream's declared schema
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` per stream
- `connector.py` — implementation (config resolution, transport seam, whole-hour
  window mapping, 7-day tiling, `active_entities` discovery, projection,
  ordering, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_x_ads_connector.py`.
