# YouTube Analytics connector

Extracts fixed-schema daily YouTube Analytics reports — channel-level and
per-video — from the YouTube Analytics API's `reports.query` method so balt
pipelines can load views, watch time, and subscriber movement next to their
other warehouse data. This connector is distinct from the archived Google
Ads connector: it targets a different API (`youtubeanalytics.googleapis.com`
vs the Google Ads API), a different auth token scope, and a different
capability path (`connectors/youtube-analytics` vs `connectors/google-ads`).

## Endpoint and window mapping

`GET https://youtubeanalytics.googleapis.com/v2/reports` with:

- `startDate` / `endDate` — inclusive `YYYY-MM-DD` bounds computed solely
  from `window.start` / `window.end` (UTC dates; never the wall clock), so at
  most the boundary days are over-fetched.
- `ids` — `channel==MINE` (the default) or `channel==<channel_id>` when
  `BALT_YOUTUBE_ANALYTICS_CHANNEL_ID` is configured.
- `dimensions` — `day` for `daily`, `day,video` for `video_daily`.
- `metrics` — the stream's fixed declared metric list in declared order.
- `sort=day` — server-side stability; the connector still re-sorts
  client-side (`daily` by `day`, `video_daily` by (`day`, `video`)) before
  batching, so row order never depends on the server.

Every row is then re-checked client-side: the `day` label's UTC midnight must
lie in the half-open interval `[start, end)`. Because the API bounds are
inclusive days, the consequences are honest and day-granular:

- a window starting after midnight excludes that day's row (the row carries
  the whole day's aggregate);
- a window ending after midnight includes the day whose midnight is inside it;
- a fully sub-day window yields zero rows — no partial-day row is ever
  synthesized;
- the end day returned by the inclusive `endDate` is dropped when the window
  ends at that day's midnight.

**Caveat — Pacific-time day labels:** the API's `day` values are
Pacific-time days (12:00 AM to 11:59 PM Pacific; 23/25-hour DST days), while
extraction windows are UTC. The connector materializes each label as that
date's UTC midnight — the row timestamp the half-open filter applies to.
Operators whose reporting days should be Pacific should align their windows
accordingly.

**Caveat — data latency:** analytics data typically lags 48–72 hours, and
`endDate` is effectively truncated to the last day for which all requested
metrics are processed. Recent windows may therefore be empty — a valid
zero-row stream, not an error — and early extracts of a still-settling window
may under-count; re-extraction refreshes the partition under
`overwrite_partition`.

## API reference

- [`reports.query`](https://developers.google.com/youtube/analytics/reference/reports/query)
  — endpoint, request parameters, and the `columnHeaders`/`rows` response
  shape (requires a `youtube.readonly`-scoped token).
- [Dimensions](https://developers.google.com/youtube/analytics/dimensions)
  — `day` and `video` semantics, including the Pacific-time day definition.
- [Data model](https://developers.google.com/youtube/analytics/data_model)
  — report parameter choices, data latency, and response best practices.

## Authentication and configuration

`Authorization: Bearer <access token>` — a `youtube.readonly`-scoped OAuth
access token acquired outside the connector. The connector never hardcodes
credentials and never runs an OAuth flow or token refresh; an expired token
fails fast with the API's 401 error envelope, and the orchestrator retries
the idempotent window.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `YouTubeAnalyticsSettings` (a
`pydantic-settings` `BaseSettings` class) whose field descriptions name each
variable, so `YouTubeAnalyticsSettings()` reads them directly. An explicit
constructor argument always wins over the environment, and a missing value
raises an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN` | OAuth access token sent as `Authorization: Bearer <token>` on every request | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_YOUTUBE_ANALYTICS_CHANNEL_ID` | Channel to report on as `ids=channel==<id>`; unset defaults to the authenticated channel (`ids=channel==MINE`) | No | `channel_id` |

## Streams

Both streams request the fixed metric list
`views,likes,estimatedMinutesWatched,subscribersGained,subscribersLost`.

### `daily`

`dimensions=day` — channel-level metrics per Pacific day label.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `day` | `timestamp[us, tz=UTC]` | `day` dimension (UTC midnight of the Pacific day label) |
| `views` | `int64` | `views` |
| `likes` | `int64` | `likes` |
| `estimated_minutes_watched` | `float64` | `estimatedMinutesWatched` |
| `subscribers_gained` | `int64` | `subscribersGained` |
| `subscribers_lost` | `int64` | `subscribersLost` |
| `event_date` | `date32` | derived: UTC date of `day` |

### `video_daily`

`dimensions=day,video` — the same columns as `daily` plus `video`
(`string`, nullable: deleted or private videos can report as empty labels).

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

Response projection follows the API's `columnHeaders`: declared columns are
matched positionally by name and cast to the declared types, a declared
column missing from the response raises before any batch is emitted, and
undeclared headers are ignored — the stream schema never widens.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.youtube_analytics import YouTubeAnalyticsConnector

connector = YouTubeAnalyticsConnector()  # or access_token=..., channel_id=...
for batch in connector.extract(
    "daily",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 8, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
):
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → query, `columnHeaders` projection, ordering, batching)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_youtube_analytics_connector.py`; the contract
gate case lives in `tests/contract_cases/youtube_analytics.py`.
