# Google Ads connector

Extracts fixed-schema, window-bounded streams of Google Ads campaign
statistics (impressions, clicks, cost) into Arrow record batches, so balt
pipelines can load ad performance into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the `searchStream` endpoint of the Google Ads API
v26 (the API version is the single `_API_VERSION` constant in
`connector.py`):

```
POST https://googleads.googleapis.com/v26/customers/<customer_id>/googleAds:searchStream
```

with a JSON body `{"query": "<GAQL>"}`. The GAQL query is derived solely from
the `ExtractWindow` — never the wall clock:

- `WHERE segments.date >= '<start-date>' AND segments.date <= '<end-date>'` —
  inclusive date bounds computed from `window.start` / `window.end` (the
  boundary days are over-fetched),
- `ORDER BY segments.date ASC, campaign.id ASC` — deterministic ascending
  order (rows are sorted by (`segments_date`, `campaign_id`) before batching),
- the `SELECT` list mirrors exactly the fields declared by the stream schema
  (never `SELECT *`; undeclared fields are neither requested nor read),
- a client-side re-check keeps each row only when its `segments.date`
  (interpreted as UTC midnight of that reported day) lies in the exact
  half-open `[start, end)` interval, so the query's inclusive bounds never
  emit the window's end day.

Caveats:

- GAQL date ranges are evaluated in the **customer account's time zone**
  (`customer.time_zone`), not UTC; the client-side filter keeps the contract
  UTC-scoped, so align windows to UTC days.
- A row's timestamp is its date's UTC midnight: a window starting mid-day
  excludes that day's row, and a window ending mid-day still includes a day
  whose midnight is inside the window.

`searchStream` returns all results in a single streamed JSON array of result
objects and does not support `pageToken`; the connector parses every result
object in the array.

## Authentication

- `Authorization: Bearer <access token>` on every request — the OAuth access
  token is acquired **outside** the connector (token exchange is not part of
  this package) and supplied via the constructor or environment.
- `login-customer-id` (hyphens stripped) only when calling through a manager
  account; omitted when unset.
- Developer tokens were **sunset on 2026-09-09**: they are neither required
  nor sent (Google documents the header as optional and ignored; API access
  levels attach to the OAuth Cloud project).

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `GoogleAdsSettings()` (a `pydantic-settings` `BaseSettings` class)
loads these directly from the environment, and each field's description names
its variable:

| Variable                          | Purpose                                                                   | Required                            | Constructor override  |
| --------------------------------- | ------------------------------------------------------------------------- | ----------------------------------- | --------------------- |
| `BALT_GOOGLE_ADS_ACCESS_TOKEN`    | OAuth 2.0 access token sent as `Authorization: Bearer`                    | Yes — unless `access_token=` passed | `access_token`        |
| `BALT_GOOGLE_ADS_CUSTOMER_ID`     | Customer id in the endpoint path (hyphens stripped)                       | Yes — unless `customer_id=` passed  | `customer_id`         |
| `BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID` | Optional manager account id for the `login-customer-id` header (hyphens stripped) | No                       | `login_customer_id`   |

Missing required configuration raises a `ValueError` naming the variable.
Credentials are never hardcoded.

## Streams

### `campaigns`

| Field             | Type                      | Notes                                          |
| ----------------- | ------------------------- | ---------------------------------------------- |
| `campaign_id`     | `string`                  | GAQL `campaign.id`                             |
| `campaign_name`   | `string`                  | GAQL `campaign.name`                           |
| `campaign_status` | `string`                  | GAQL `campaign.status`                         |
| `segments_date`   | `timestamp[us, tz="UTC"]` | GAQL `segments.date` as UTC midnight; window column |
| `impressions`     | `int64`                   | `metrics.impressions` (string-encoded, converted) |
| `clicks`          | `int64`                   | `metrics.clicks` (string-encoded, converted)   |
| `cost_micros`     | `int64`                   | `metrics.cost_micros` (string-encoded, converted) |
| `event_date`      | `date32`                  | derived: UTC date of `segments_date`           |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite the same partitions.

A declared field absent from a successful response raises an error naming the
stream and field before any batch is emitted; string-encoded metrics are
converted to the declared `int64`.

## API reference

- Authorization and HTTP headers:
  https://developers.google.com/google-ads/api/rest/auth — documents the
  `Authorization: Bearer` and `login-customer-id` headers used by this
  connector.
- v26 discovery document (machine-readable REST surface, including
  `googleAds:searchStream`):
  https://googleads.googleapis.com/$discovery/rest?version=v26

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.google_ads import GoogleAdsConnector

connector = GoogleAdsConnector()  # credentials from BALT_GOOGLE_ADS_* env vars
batches = connector.extract(
    "campaigns",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 2, 1, tzinfo=timezone.utc),
    ),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`GoogleAdsSettings` config resolution,
  transport, GAQL construction, projection, ordering, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/google-ads/spec.md`; unit tests live in
`tests/test_google_ads_connector.py`.
