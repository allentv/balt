# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against X's docs (2026-12-26, docs.x.com/x-ads-api):
the current Ads API documents version-12 paths; synchronous analytics is
`GET https://ads-api.x.com/12/stats/accounts/{account_id}` with required
query parameters `entity` (enum `ACCOUNT`, `CAMPAIGN`, `FUNDING_INSTRUMENT`,
`LINE_ITEM`, `PROMOTED_ACCOUNT`, `PROMOTED_TWEET` — there is no bare `TWEET`
entity), `entity_ids` (comma-separated, up to 20), `start_time`/`end_time`
(ISO 8601, whole hours, **end exclusive**), `granularity` (`DAY`/`HOUR`/
`TOTAL`), `metric_groups` (`BILLING`, `ENGAGEMENT`, `VIDEO`,
`WEB_CONVERSION`, `MOBILE_CONVERSION`, `LIFE_TIME_VALUE_CONVERSION`), and
`placement` (single value: `ALL_ON_TWITTER`, `SPOTLIGHT`, `TREND`). The
synchronous endpoint allows at most a 7-day range and 250 requests per 15
minutes (user-level); 429 responses carry `x-rate-limit-reset`, 503 carries
`retry-after`. Entity discovery is
`GET /12/stats/accounts/{account_id}/active_entities` (same `entity`,
`start_time`, `end_time`, up to a 90-day range) returning `data[]` entries of
`entity_id` with activity bounds and placements. Responses are
`{"data": [{"id", "id_data": [{"segment", "metrics"}]}]}` where each metric
is an array aligned to the requested time buckets from `start_time`; a null
value means the entity did not serve. Auth is an OAuth 2.0 Bearer access
token (user context). The brief's `/2/insights` path does not appear in the
current docs (an unauthenticated probe of the legacy path returns 403, which
is inconclusive), so this design targets the documented stats endpoint.
`DAY` granularity requires start/end aligned to midnight **in the account's
time zone**; `HOUR` accepts any whole-hour range.

## Goals / Non-Goals

**Goals:**

- Two fixed-schema streams (`campaigns`, `promoted_tweets`) windowed on hourly
  bucket start times, exact half-open `[start, end)` selection, deterministic
  order, full entity coverage via per-window discovery.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Segmented analytics (`segmentation_type` — asynchronous endpoint only),
  asynchronous jobs/downloads, or the other placements (`SPOTLIGHT`,
  `TREND`) — `placement=ALL_ON_TWITTER` is fixed per request.
- Other metric groups beyond `ENGAGEMENT` + `BILLING` (conversion groups are
  documented to be requested separately), or the campaign-management write
  endpoints.
- OAuth token exchange or refresh inside the connector (the token is supplied
  via constructor/environment; token acquisition stays outside).
- Automatic retry/backoff on 429/503 (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Alternatives:
   `requests`/`httpx` — rejected (core dependency rule allows no HTTP
   libraries); the X API client libraries — rejected (vendor SDK outside the
   dependency budget, hides the transport seam).
2. **Injectable transport seam.** The connector calls an HTTP function passed
   to the constructor (`transport=...`), defaulting to the stdlib
   implementation. Tests inject a fake returning canned status/body pairs.
   Alternative: monkeypatching urllib — rejected (brittle).
3. **`granularity=HOUR`, not `DAY`.** The window's `[start, end)` semantics
   map exactly onto hourly buckets (bucket start ∈ window), sub-day windows
   work without special-casing, and — unlike `DAY` — `HOUR` has no
   alignment requirement, so the connector does not need to know the ad
   account's time zone to avoid rejected requests. Alternative: `DAY` with
   midnight snapping — rejected: alignment must be midnight in the account's
   time zone, which the connector cannot know without an extra account read,
   and day buckets would re-introduce the sub-day ambiguity the daily
   connectors have to document.
4. **Window → whole-hour request bounds, then exact client-side re-filter.**
   `extract()` floors `start` and ceils `end` to whole hours (purely from
   `ExtractWindow`, never wall clock) and re-checks each parsed bucket start
   against `[start, end)` while building rows, so the endpoint's exclusive
   `end_time` and the outward snapping never leak into the contract.
5. **Sub-window splitting for the 7-day limit.** Windows longer than 7 days
   are tiled with consecutive whole-hour sub-windows (mirrors the fireworks
   31-day split); requests run in chronological order and rows are finally
   sorted, so splits are invisible in the output.
6. **Entity discovery per window.** `extract()` first calls
   `active_entities` for the stream's entity type and the same window bounds,
   sorts ids ascending (deterministic request and emission order), and chunks
   them at 20 per stats request — the documented `entity_ids` cap. An empty
   discovery result skips the stats calls and yields a valid zero-row stream.
   Alternative: configured entity id lists — rejected: operators would have to
   maintain ids by hand and new campaigns would be missed silently.
7. **Spec-driven projection with aligned metric arrays.** The request carries
   fixed `metric_groups=ENGAGEMENT,BILLING` and `placement=ALL_ON_TWITTER`;
   parsing reads only declared keys (`impressions`, `clicks`, `engagements`,
   `billed_charge_local_micro`). A declared metric key missing from an
   entity's metrics raises naming the stream and field before any batch;
   null values emit NULL (nullable columns — the API's documented "did not
   serve" signal, never fabricated zeros); a metric array whose length does
   not match the requested bucket count raises as a misaligned payload rather
   than shifting timestamps. Undeclared metrics (`video_*`, conversion
   groups) are dropped, never read.
8. **Auth and config resolution.** Constructor `access_token` /
   `account_id` override `BALT_X_ADS_ACCESS_TOKEN` / `BALT_X_ADS_ACCOUNT_ID`;
   missing values raise naming the variable. Environment loading goes through
   a `pydantic-settings` `BaseSettings` subclass (`XAdsSettings`) whose field
   descriptions name each variable, so settings load directly from the
   environment. Requests send `Authorization: Bearer <token>`.
9. **Errors preserve context.** The endpoint's `errors` array raises with the
   reported messages; 429 raises with status and `x-rate-limit-reset`, 503
   with `retry-after`; other non-2xx raise with status, endpoint, and body
   snippet; malformed JSON raises describing the parse failure. No partial
   batch is emitted from a failed request (rows buffer until every sub-window
   and chunk succeeds).
10. **Schema and load shape.** Fixed module-level `StreamSpec`s in
    `schemas.py`: `entity_id` string, `bucket_start`
    `timestamp[us, tz="UTC"]`, metrics as declared nullable int64
    (`billed_charge_local_micro` stays in micros to avoid float money),
    derived `event_date` (`date32`, UTC date of the bucket) as
    `partition_by=("event_date",)` with the default
    `write_mode="overwrite_partition"`; batches of 10,000 rows
    (`_BATCH_ROWS` house constant) after the stable
    (`entity_id`, `bucket_start`) sort.
11. **Package layout.** `src/balt/connectors/x_ads/` keeps `__init__.py`
    import-only: it re-exports `XAdsConnector`, the stream-binding dataclass,
    and the declared `StreamSpec`s. `schemas.py` holds the fixed stream
    schemas, `connector.py` holds transport, window splitting, discovery,
    projection, ordering, and error handling, `README.md` documents the
    endpoint, auth, environment variables, streams, and a usage example, and
    `CHANGELOG.md` tracks connector revisions. Alternative: folding the
    implementation back into `__init__.py` — rejected: the required layout
    separates imports, implementation, and docs.

## Risks / Trade-offs

- [Hourly buckets produce 24× the rows of day buckets] → bounded by window
  size and entity count (7-day sync limit caps requests anyway); rows
  partition by `event_date`, and metric arrays are plain int columns.
- [Metric arrays finalized late (spend locks after ~3 days, metrics after 24
  hours)] → re-extracting a closed window refreshes the partition under
  `overwrite_partition`; determinism covers identical sources, not vendor
  restatements.
- [Rate limits (250 req/15 min) abort a wide account's extract] → fail fast
  with `x-rate-limit-reset` surfaced; orchestrator retries the window, which
  is idempotent.
- [Entity absent from `data` though discovered] → contributes no rows
  (documented); a present entity with a misaligned metric array raises rather
  than misaligning timestamps.
- [The undocumented legacy `/2/insights` path returns different shapes] → the
  connector targets only the documented `/12/stats/accounts/{account_id}`
  endpoint; if X revendors the path, the single base-URL constant changes and
  the mocked tests still pin behavior.
- [Account-level metric gaps at `PROMOTED_TWEET` level (engagement family
  differences)] → the declared schema keeps only metrics valid for both
  streams' entities.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, entity discovery, hour-bucket window mapping, and splitting
are settled above.
