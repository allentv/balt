# Facebook Marketing connector

Extracts the **structure** side of a Meta ad account as three window-bounded
object-metadata streams — who the audiences are, how ad sets are configured,
and what creatives the ads use — from the Graph API Marketing endpoints.
Deliberately separate from the `facebook_ads` connector, which owns the daily
performance **insights** streams (`…/insights`); this connector never calls
the insights endpoint, uses different env vars, streams, and edges, and shares
no schema or requirement with it.

## Endpoint and window mapping

Every stream reads one edge of
`https://graph.facebook.com/v27.0/act_<ad_account_id>` (the Graph API version
is pinned by the connector), page by page (`limit` at the page cap,
`paging.next` until it is absent — a full scan of the edge), and applies the
window **client-side** as an exact half-open `[start, end)` filter on the
row's creation timestamp. Bounds derive only from `window.start`/`window.end`
(never the wall clock); creation time is stable, so an unchanged account
yields identical reruns and objects are never re-emitted under a later
window.

| Stream | Edge | Creation-time anchor (→ `created_at`) |
| ------ | ---- | ------------------------------------- |
| `custom_audiences` | `GET /v27.0/act_<id>/customaudiences` | `time_created` (epoch seconds) |
| `ad_sets` | `GET /v27.0/act_<id>/adsets` | `created_time` (ISO 8601) |
| `creatives` | `GET /v27.0/act_<id>/ads` + `creative{…}` expansion | the owning ad's `created_time` (ISO 8601) |

- **Creatives are windowed through their owning ad**: the `AdCreative` object
  exposes no creation time of its own, so each row (grain: creative usage by
  ad — it carries `ad_id`) is keyed on the ad's creation time; a creative
  reused by ads created in different windows appears in each of those windows.
- **Edits do not move objects between windows**: the window key is creation
  time, so a later edit (status change, rename) keeps the object in its
  original window. Capturing current state belongs to periodic full-refresh
  loads, not window-bounded extraction.
- Rows are emitted in a stable total order (`event_date` ascending, then the
  entity id), flushed in 10,000-row batches; pages buffer before emission, so
  a failure on any page aborts with zero batches.

## Authentication and configuration

Authentication is a Meta OAuth access token (system-user or long-lived user
token, acquired **outside** the connector — never minted or refreshed here)
sent as `Authorization: Bearer <access_token>` on every request. HTTP uses
the standard library (`urllib`) behind an injectable `transport=` seam — no
extra dependency, and tests substitute a fake transport instead of the
network.

## Environment variables

Environment loading goes through `FacebookMarketingSettings` (a
`pydantic-settings` `BaseSettings` class) whose field descriptions name each
variable, so `FacebookMarketingSettings()` reads them directly. An explicit
constructor argument always wins over the environment, and a missing value
raises an error naming the variable. These are distinct from the archived
`facebook_ads` connector's `BALT_FACEBOOK_*` variables so the two connectors
configure independently.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN` | Meta OAuth access token sent as `Authorization: Bearer` on every request | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID` | Ad account id used as `act_<id>` in every edge path, with or without the `act_` prefix | Yes, unless `ad_account_id=` is passed | `ad_account_id` |

## Streams

### `custom_audiences`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `audience_id` | `string` | `id` |
| `audience_name` | `string` | `name` |
| `description` | `string` | `description` (nullable) |
| `subtype` | `string` | `subtype` (nullable) |
| `audience_size` | `int64` | `audience_size` |
| `created_at` | `timestamp[us, tz=UTC] | window column: `time_created` (epoch seconds) |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `ad_sets`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `ad_set_id` | `string` | `id` |
| `ad_set_name` | `string` | `name` |
| `campaign_id` | `string` | `campaign_id` |
| `configured_status` | `string` | `configured_status` (nullable) |
| `created_at` | `timestamp[us, tz=UTC] | window column: `created_time` (ISO 8601) |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `creatives`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `creative_id` | `string` | `creative.id` |
| `ad_id` | `string` | `id` (the owning ad) |
| `creative_name` | `string` | `creative.name` (nullable) |
| `status` | `string` | `creative.status` (nullable) |
| `title` | `string` | `creative.title` (nullable) |
| `body` | `string` | `creative.body` (nullable) |
| `object_type` | `string` | `creative.object_type` (nullable) |
| `created_at` | `timestamp[us, tz=UTC] | window column: the owning ad's `created_time` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Projection is spec-driven: each request's `fields` list mirrors exactly the
declared schema, undeclared response fields are dropped, and a declared field
absent from a row of a successful response raises naming the stream and the
field before any batch is emitted (schema drift is an error, never a
NULL-fill).

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)` for all three streams, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

## API reference

- Custom audiences edge:
  https://developers.facebook.com/docs/marketing-api/reference/ad-account/customaudiences/
  and the Custom Audience object:
  https://developers.facebook.com/documentation/ads-commerce/marketing-api/reference/custom-audience
- Ad sets edge:
  https://developers.facebook.com/documentation/ads-commerce/marketing-api/reference/ad-account/adsets
- Ad (adgroup) object: https://developers.facebook.com/docs/graph-api/reference/adgroup/
- Ad Creative object: https://developers.facebook.com/docs/graph-api/reference/adcreative/
- Graph API changelog (version pinning):
  https://developers.facebook.com/docs/graph-api/changelog
- Field expansion (`creative{…}`):
  https://developers.facebook.com/docs/graph-api/guides/field-expansion
- Error handling: https://developers.facebook.com/docs/graph-api/guides/error-handling

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.facebook_marketing import FacebookMarketingConnector

# Credentials fall back to BALT_FACEBOOK_MARKETING_ACCESS_TOKEN and
# BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID when omitted.
connector = FacebookMarketingConnector()  # or access_token=..., ad_account_id=...
batches = connector.extract(
    "custom_audiences",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 3, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings, transport seam, edge binding,
  pagination, window filter, parsing, batching)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_facebook_marketing_connector.py`, with the
contract-gate factory in `tests/contract_cases/facebook_marketing.py`.
