# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `facebook_ads`
exemplar establishes the HTTP SaaS pattern this change follows: fixed
module-level `StreamSpec`s in `schemas.py`, an injectable stdlib-HTTP
transport seam, constructor-over-environment config through a
`pydantic-settings` `BaseSettings` class, exact client-side half-open
filtering over over-fetched server bounds, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library.

API facts verified against Google's official YouTube Analytics docs on
2026-12-26:

- `reports.query` is `GET https://youtubeanalytics.googleapis.com/v2/reports`
  with required `ids` (`channel==MINE`, `channel==CHANNEL_ID`, or
  `contentOwner==OWNER`), `startDate`/`endDate` (`YYYY-MM-DD`), and
  `metrics` (comma-separated); optional `dimensions`, `filters`, `sort`.
  "API requests to this method now require access to the
  `https://www.googleapis.com/auth/youtube.readonly` scope"
  (developers.google.com/youtube/analytics/reference/reports/query).
- The `day` dimension aggregates one row per day, and "All dates refer to
  the time period beginning at 12:00 AM Pacific time (UTC-7 or UTC-8) and
  ending at 11:59 PM Pacific time on the specified day"; DST days are 23/25
  hours (developers.google.com/youtube/analytics/dimensions). Two
  time-based dimensions may not be combined (`day,month` is invalid).
- The response is `{kind, columnHeaders: [{name, dataType, columnType}],
  rows: [[...]]}` — headers are the requested dimensions in order followed
  by the requested metrics in order, rows are positional arrays matching
  them, and "If no data is available for the query, `rows` is omitted"
  (developers.google.com/youtube/analytics/reference/reports/query).
- Data latency is typically 48–72 hours, and `endDate` is effectively
  truncated to the last day for which **all** requested metrics are
  processed (developers.google.com/youtube/analytics/data_model).
- Failures use the standard Google error envelope
  `{"error": {"code": 401, "message": "...", "errors": [...]}}`.
- This change is distinct from the archived `google-ads` change: different
  API host (`youtubeanalytics.googleapis.com` vs Google Ads API), different
  auth token scope, different capability path
  (`connectors/youtube-analytics` vs `connectors/google-ads`), and
  different data (channel performance vs ad campaigns).

Material assumptions recorded explicitly:

- The five chosen metrics — `views`, `likes`, `estimatedMinutesWatched`,
  `subscribersGained`, `subscribersLost` — form a valid report combination
  with `dimensions=day` and `dimensions=day,video` (all are basic
  statistics metrics documented for channel reports; the sample "Daily
  watch time metrics" request combines `views`,
  `estimatedMinutesWatched`, `subscribersGained` with `day`). An invalid
  combination would surface as an API error anyway, which the connector
  propagates rather than masking.
- Each stream requests its dimensions/metrics in declared column order so
  `columnHeaders` can be matched positionally; header names are matched by
  name first (renames on Google's side raise, never mis-align).
- A `day` row's label is that Pacific calendar day; the declared row
  timestamp is UTC midnight of the label (the facebook-ads account-time-zone
  treatment).

Alternatives considered: caller-declared metrics/dimensions (neo4j/valkey
camp — rejected: valid metric/dimension combinations are constrained per
report, and a caller-configurable shape would make the dataset named by the
stream vary per run); the YouTube Data API v3 (`youtube/v3` — rejected:
different resource model, no analytics aggregates); the
`youtubeReporting`/`bulkReportJobs` batch API (rejected: job lifecycle
management and 24h+ latency for what one report call returns);
`google-auth` for token minting (rejected — adds a dependency; the access
token is supplied like the facebook-ads token); `requests`/httpx (rejected —
core dependency rule).

## Goals / Non-Goals

**Goals:**

- A `YouTubeAnalyticsConnector` with `name = "youtube-analytics"` and two
  fixed-schema streams (`daily`, `video_daily`) with day-granular window
  mapping, exact half-open row selection, `columnHeaders`-driven
  projection, deterministic order, and zero-batch guarantees on every
  failure path.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- `contentOwner==` (content-owner/multi-channel-network) reports,
  `filters=`/`breakdowns` beyond the declared dimensions, custom or
  revenue metrics (`cpm`, `grossRevenue`, ...), and the `month`/`week` time
  dimensions.
- OAuth flows or token refresh inside the connector (a
  `youtube.readonly`-scoped access token is supplied via
  constructor/environment).
- Retry/backoff on rate limits or 5xx (the orchestrator retries; loads are
  idempotent via `overwrite_partition`). A shared base class with other
  connectors — the protocol is structural.

## Decisions

1. **Package layout and schema style.** `src/balt/connectors/youtube_analytics/`
   with import-only `__init__.py` re-exporting `YouTubeAnalyticsConnector`
   and the two declared `StreamSpec` constants, `schemas.py` with the fixed
   module-level schemas, `connector.py`, `README.md`, `CHANGELOG.md`. The
   package directory uses underscores (importable, matching `facebook_ads`,
   `google_play_console` precedent) while the capability/spec path is the
   kebab-case `connectors/youtube-analytics` required by the change id.
   Fixed schemas (postgres/facebook camp), not caller-declared bindings: the
   chosen metric sets are fixed per stream so the dataset named by the
   stream always has one shape.
2. **Transport: stdlib `urllib.request` + `json` with an injectable
   `transport=` constructor seam** (`Transport = Callable[[str,
   Mapping[str, str]], tuple[int, bytes]]`, the facebook_ads shape). Every
   request carries `Authorization: Bearer <access token>` against
   `https://youtubeanalytics.googleapis.com/v2/reports`.
3. **Stream ↔ query binding.** `daily` requests `dimensions=day`;
   `video_daily` requests `dimensions=day,video`; each requests exactly its
   declared metrics as a comma-separated list in declared order plus
   `sort=day` (server-side stability) — row order is still re-established
   client-side (Decision 6). `ids` is `channel==<BALT_YOUTUBE_ANALYTICS_CHANNEL_ID>`
   when configured, else `channel==MINE`. Unknown stream names raise
   listing the declared streams.
4. **Window mapping (day granularity, facebook-ads style).** `extract()`
   computes `startDate = window.start` UTC date and
   `endDate = window.end` UTC date — inclusive `YYYY-MM-DD` bounds,
   over-fetching at most the boundary days — and never reads wall-clock
   time. Every row is then re-checked client-side: the `day` label's UTC
   midnight must lie in `[start, end)`. Same honest sub-day consequences as
   facebook-ads: a window starting after midnight excludes that day's row,
   a window ending after midnight includes the day whose midnight is inside
   it (the row carries the whole day's aggregate), a fully sub-day window
   yields zero rows; windows align to UTC days (the label itself is a
   Pacific day — README caveat).
5. **`columnHeaders`-driven projection.** The request asks for exactly the
   declared columns; `columnHeaders[i].name` must be one of the declared
   columns and every declared column must appear — a declared column
   missing from `columnHeaders` raises naming the stream and column before
   any batch; headers that are not declared are ignored (never widen);
   rows are zipped positionally against the matched headers and cast to the
   declared Arrow types (`columnHeaders.dataType` is informational only —
   the declared schema decides). A row shorter than the header list raises.
   A response with no `rows` array (no data yet) is a valid zero-row
   result.
6. **Deterministic order and buffering.** The whole report (single
   response) is parsed, filtered, and sorted before emission — `daily`
   ascending by `day`, `video_daily` ascending by (`day`, `video`) — then
   flushed in 10,000-row batches (`_BATCH_ROWS`). A failed or malformed
   response therefore always yields zero batches.
7. **Schema and load shape.** `daily`: `day` (`timestamp[us, tz="UTC"]`,
   UTC midnight of the reported day), `views` (int64), `likes` (int64),
   `estimated_minutes_watched` (float64), `subscribers_gained` (int64),
   `subscribers_lost` (int64), derived `event_date` (`date32`);
   `video_daily` adds `video` (string, nullable — deleted/private videos
   can report as empty labels). Both use `partition_by=("event_date",)` and
   the default `write_mode="overwrite_partition"`.
8. **Config resolution.** `YouTubeAnalyticsSettings(BaseSettings)` with
   `env_prefix="BALT_YOUTUBE_ANALYTICS_"` (`access_token` required,
   `channel_id` optional, field descriptions naming each variable);
   constructor arguments override the environment; a missing token raises
   naming the `BALT_...` variable; the token is never logged.
9. **Errors preserve context.** Google error envelopes raise with `code`,
   `message`, and the first inner `error` reason when present; HTTP-level
   failures raise with status, endpoint, and a body snippet; a body without
   `columnHeaders` raises describing the parse failure. No partial batch is
   emitted from a failed response.
10. **Tests fake the transport at one seam.**
    `tests/test_youtube_analytics_connector.py` injects a fake transport and
    covers the five mandated cases through `assert_connector_contract`,
    plus: day-boundary rows kept/dropped (inclusive `endDate` never leaks),
    request assertions (`startDate`/`endDate` from the window only,
    `dimensions`/`metrics` per stream, `ids=channel==MINE` default vs
    configured channel id), `columnHeaders` projection (extra header leaves
    the stream unchanged; missing declared header raises with zero batches;
    short row raises), omitted-`rows` zero-row response, config precedence
    and env-var naming, and batching at `_BATCH_ROWS = 2`. The contract
    gate registers a `_youtube_analytics_contract_case` factory in
    `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- **Pacific-day labels vs UTC window contract** → the declared `day`
  timestamp is UTC midnight of the label; operators whose reporting days
  should be Pacific align windows accordingly (README caveat; same class of
  trade-off as facebook-ads' account-time-zone days).
- **48–72 h latency and end-date truncation** → recent windows may be empty
  (valid zero-row stream) and early extracts of a still-settling window may
  under-count; re-extraction refreshes the partition under
  `overwrite_partition`. Determinism covers identical sources, not vendor
  restatements.
- **Metric-combination validity** → an invalid combination is an API error
  surfaced verbatim; no silent fallback to fewer metrics (a fallback would
  make the stream's schema depend on server behavior).
- **Single-response reports** → no pagination concern, but a very large
  `video_daily` window materializes in memory before sorting — bounded by
  the orchestrator's window slicing.
- **Token expiry mid-extract** → fails fast with the 401 error envelope;
  orchestrator retries the idempotent window.
- **No live integration test** → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
`_youtube_analytics_contract_case` factory, and the change archives with no
SPEC.md or pyproject.toml version edit.
