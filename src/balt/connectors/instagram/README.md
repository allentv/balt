# Instagram connector

Window-bounded extraction from the Instagram Graph API (pinned `v27.0`) for
a professional (business or creator) account: daily account insights in
long format and post metadata, both ready for idempotent
`overwrite_partition` loads.

## Endpoint and window mapping

Two edges, one per declared stream:

| Stream | Edge | Window parameters |
| ------ | ---- | ----------------- |
| `account_insights` | `GET /v27.0/<account-id>/insights` (`period=day`, `metric_type=time_series`, fixed metric list) | `since`/`until` = `int(window.start.timestamp())` / `int(window.end.timestamp())` |
| `media` | `GET /v27.0/<account-id>/media` (explicit `fields`, cursor pagination via `paging.next`) | `since`/`until`, as above, plus `limit=100` |

The Graph API's `since`/`until` are **inclusive**, so every returned row is
re-checked client-side against the exact half-open `[start, window.end)`
interval — `account_insights` rows keyed on `period_end`, `media` rows on
the post's `timestamp`. A value exactly at `window.end` is dropped; a value
exactly at `window.start` is kept. Bounds are derived purely from the
`ExtractWindow` argument — never from the wall clock — so a historical
window extracted later returns exactly its own rows.

**Period-close anchoring.** Insight rows are keyed on `end_time`, the
period close: a UTC-day window `[D 00:00, D+1 00:00)` captures the
account-local day whose close falls inside it. For a UTC-8 account, local
day `D` closes at `D+1 08:00Z`, so it lands in the `D+1` UTC window. The
API does not report the account's time zone, so rows are never re-anchored.

`account_insights` rows are **long format** — one row per
(`metric`, `period_end`) — so a metric with no data for the range
contributes no row instead of a NULL-filled one. The Graph API returns an
**empty data set, not zeros**, for unavailable metric ranges; the connector
honors that: a requested metric absent from the response, or present with
an empty `values` array, yields zero rows and does not raise. A malformed
value entry (missing `value`/`end_time`) still raises before any batch is
emitted.

## API reference

- [Instagram account insights](https://developers.facebook.com/docs/instagram-platform/api-reference/instagram-user/insights)
- [Instagram media edge](https://developers.facebook.com/docs/instagram-platform/instagram-graph-api/reference/ig-user/media/)

## Authentication and configuration

Requests carry `Authorization: Bearer <token>` where the token is a
Facebook Login / system-user token with the `instagram_basic` and
`instagram_manage_insights` permissions (plus `pages_read_engagement` when
the app user's Page role requires it). The token is provisioned outside the
connector — this connector never mints or refreshes OAuth tokens and holds
no hardcoded credentials. HTTP uses the standard library (`urllib`) behind
an injectable `transport=` seam — no extra dependency, and tests substitute
a fake transport instead of the network.

## Environment variables

Environment loading goes through `InstagramSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`InstagramSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_INSTAGRAM_ACCESS_TOKEN` | Facebook Login / system-user access token (`instagram_basic` + `instagram_manage_insights`) | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_INSTAGRAM_ACCOUNT_ID` | Instagram professional (business or creator) account id | Yes, unless `account_id=` is passed | `account_id` |

## Streams

### `account_insights`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `metric` | `string` | response `name` (fixed set: `reach`, `viewers`, `active_follower_count`) |
| `value` | `int64` | `values[].value` |
| `period_end` | `timestamp[us, tz=UTC]` | window column: `values[].end_time` (period close) |
| `event_date` | `date32` | derived: UTC date of `period_end` |

Metric availability caveats: several follower metrics need an account with
≥ 100 followers; `active_follower_count` data only starts 2026-07-07;
`viewers` is retained for 200 days; data can be delayed up to 48 hours —
backfill a window only after the data has landed.

### `media`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `caption` | `string` (nullable) | `caption` (the source may omit it) |
| `media_type` | `string` | `media_type` |
| `permalink` | `string` (nullable) | `permalink` (the source may omit it) |
| `timestamp` | `timestamp[us, tz=UTC]` | window column: `timestamp` |
| `event_date` | `date32` | derived: UTC date of `timestamp` |

`like_count` and `media_url` are deliberately not declared: the API omits
them in normal situations (hidden likes, copyrighted-audio videos), which
would otherwise look like schema drift. The edge returns at most the
10,000 most recently created media — on very large accounts a single
window's scan is bounded by that cap (stories are not on this edge).

Load shape for both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are emitted in a stable
order (`period_end`/`timestamp` ascending, then `metric`/`id`), so reruns
of an unchanged window are byte-for-byte deterministic.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.instagram import InstagramConnector

connector = InstagramConnector()  # or access_token=..., account_id=...
batches = connector.extract(
    "account_insights",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

Credentials come from `BALT_INSTAGRAM_ACCESS_TOKEN` and
`BALT_INSTAGRAM_ACCOUNT_ID` unless passed to the constructor.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → request, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_instagram_connector.py`.
