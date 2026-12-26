# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The archived
`facebook-ads` change establishes the HTTP-SaaS pattern this change follows:
module-level frozen `StreamSpec` constants in `schemas.py`, a
`pydantic-settings` settings class for `BALT_*` environment variables,
stdlib `urllib` transport behind an injectable seam, exact client-side
half-open filtering over inclusive API bounds, deterministic ordering, and
`assert_connector_contract` coverage. Core dependencies are pyarrow and
pydantic-settings, so HTTP stays standard-library.

API facts verified against Apple's docs (2026-12-26):

- The current surface is the **Apple Ads Platform API (v1)**; the older
  Campaign Management API (`api.searchads.apple.com/api/v5`) is deprecated
  with a announced sunset of **2027-01-26**
  (https://developer.apple.com/documentation/apple_ads/implementing-oauth-for-the-apple-search-ads-api),
  so this connector targets v1.
- Report endpoints follow `POST /query`:
  `https://api.ads.apple.com/v1/reports/apps/campaigns/query`,
  `.../apps/adgroups/query` (also `ads`, `keywords`, `searchterms`);
  the org/ad-account context goes in the `X-AP-Context` header
  (https://apple-docs.everest.mt/docs/apple-ads-platform-api/get-app-campaign-reports/,
  .../get-app-ad-group-reports/, and the API preview guide
  https://ads.apple.com/adsdam/app-store/us/en_us/documents/api-preview-guide.pdf,
  which documents `adAccountId` replacing `orgId` for v1).
- The request body is `AppsReportingRequest`: `timeRange {start, end,
  timeZone: "ORTZ"|"UTC", granularity: "HOURLY"|"DAILY"|"WEEKLY"|"MONTHLY"}`,
  `filters` (`{field, operator, value: [...]}` — e.g.
  `{"field": "campaignId", "operator": "EQUALS", "value": ["444555666"]}`),
  `fields`, `sorting`, `pagination {offset, pageSize}` (maximum 5000,
  default 100), `groupBy`, `options.includeRows` (`GRAND_TOTAL`,
  `EMPTY_METRICS` — Apps only, cannot combine with `groupBy`)
  (https://developer.apple.com/documentation/apple-ads-platform-api/appsreportingrequest).
- Granularity constraints: `HOURLY` ≤ 7 days, `DAILY` ≤ 90 days, `WEEKLY` ≥
  14 days, `MONTHLY` ≥ 90 days; "to request a single day of data, omit
  granularity entirely" and results come back in `totalMetrics` only
  (https://apple-docs.everest.mt/docs/apple-ads-platform-api/get-app-campaign-reports/).
- Row shape: each row has `metadata` (entity identifiers/name), a
  `totalMetrics` aggregate for the full range, and — only when `granularity`
  is set — `granularMetrics[]`, one entry per period with a `date`
  (`YYYY-MM-DD`) field
  (https://apple-docs.everest.mt/docs/apple-ads-platform-api/appscampaignreportrow/).
  Campaign metrics vocabulary (`AppsCampaignMetrics`): `impressions`,
  `taps`, `ttr`, `localSpend` (`{amount, currency}`), `cpt`, `cpm`,
  `tapInstalls`, `totalInstalls`, … and `date`
  (https://apple-docs.everest.mt/docs/apple-ads-platform-api/appscampaignmetrics/).
- Ad group reports **require** a `campaignId` filter; campaign reports do
  not (https://developer.apple.com/documentation/apple-ads-platform-api/appsreportingrequest;
  https://apple-docs.everest.mt/docs/apple-ads-platform-api/get-app-ad-group-reports/).
- Responses share one envelope: `result {rows[], summary.grandTotal}`,
  `pagination`, `error`
  (https://apple-docs.everest.mt/docs/apple-ads-platform-api/reports/);
  HTTP status codes 400/401/403/404/429/500 are documented per endpoint.
- OAuth: tokens are minted outside the API host via Apple's client-credentials
  flow (`POST https://appleid.apple.com/auth/oauth2/token` with a
  self-signed ES256 JWT as `client_secret`, scope `searchadsorg`)
  (https://developer.apple.com/documentation/apple_ads/implementing-oauth-for-the-apple-search-ads-api).

**Assumptions recorded explicitly:** (a) the ad account id configured in
`BALT_APPLE_ADS_AD_ACCOUNT_ID` is the Platform API `adAccountId` carried in
`X-AP-Context`; (b) requested `fields` are echoed on every returned metric
object (rows with no metric activity are excluded by default, and the
connector enumerates campaigns with `EMPTY_METRICS` where completeness
matters); (c) `granularMetrics[].date` is a plain calendar date string that
parses as `date32` under the requested `timeZone`.

## Goals / Non-Goals

**Goals:**

- An `AppleAdsConnector` with `name = "apple-ads"` and two fixed-schema
  streams (`campaigns`, `ad_groups`) windowed on daily report rows, exact
  half-open `[start, end)` row selection, deterministic ascending order.
- Honest chunking of long windows against the documented per-request
  granularity caps, and a correct ad group flow despite the mandatory
  `campaignId` filter.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Keyword, search-term, ad-level, or Brands (Apple Maps) reports; `groupBy`
  breakdowns (device, geography, demographics); `HOURLY`/`WEEKLY`/`MONTHLY`
  granularity — daily is the stream grain.
- OAuth token minting (the self-signed-JWT client-credentials flow) or
  refresh inside the connector; token acquisition stays outside, per the
  facebook-ads precedent.
- Entity-name/enrichment endpoints beyond what the report's `metadata`
  returns, automatic retry/backoff on 429 (the orchestrator retries; loads
  are idempotent via `overwrite_partition`), and the deprecated v5 Campaign
  Management API.

## Decisions

1. **Target the Apple Ads Platform API (v1), not Campaign Management v5.**
   v5 reports (`api.searchads.apple.com/api/v5/reports/...`) were the
   alternative: a stable, well-documented request/response shape — but Apple
   has announced its sunset for 2027-01-26, a month away, so a new
   connector must not be built on it. Alternatives considered: **v5
   Campaign Management API** (rejected: deprecated, sunset imminent);
   **`apple-ads`/Airbyte-style SDK wrappers** (rejected: new dependency
   outside the pyarrow + pydantic-settings budget; the report envelope is
   small enough for stdlib `urllib`).
2. **Package layout follows the postgres/facebook-ads house pattern**: a new
   `src/balt/connectors/apple_ads/` folder with `__init__.py` re-exporting
   `AppleAdsConnector` (and the declared specs), `schemas.py` holding the
   module-level frozen `StreamSpec` constants, `connector.py` holding
   settings, transport, window mapping, chunking, pagination, projection,
   ordering, and error translation, plus `README.md` and `CHANGELOG.md`.
   Apple Ads reports have a stable, documented schema, so this is the
   fixed-schema camp (not the neo4j/valkey caller-declared camp). The
   contract gate discovers `AppleAdsConnector` structurally.
3. **Stream ↔ endpoint binding.** `campaigns` → `POST
   /v1/reports/apps/campaigns/query`; `ad_groups` → `POST
   /v1/reports/apps/adgroups/query`. `extract()` resolves the endpoint from
   the requested stream (unknown stream → error listing declared names).
   Alternative: a constructor-configured level — rejected: stream names
   double as dataset names, so row granularity must be fixed per stream.
4. **Window → `timeRange`, chunked to the granularity caps.** Bounds derive
   only from `ExtractWindow` (never wall clock). Let `sd` = UTC date of
   `window.start`, `ed` = UTC date of `window.end`: the query covers
   `[sd, ed]` inclusive (over-fetching at most one boundary day), split into
   consecutive spans of ≤ 90 days for `DAILY` requests. Each chunk carries
   `timeZone` from `BALT_APPLE_ADS_TIME_ZONE` (default `UTC`, so report days
   are UTC days; `ORTZ` available for accounts that want organization-day
   boundaries). A chunk where `sd == ed` omits `granularity` and its
   `totalMetrics` become that day's row (the documented single-day shape).
   Every flattened row is then re-checked client-side: emitted iff
   `date(event_date)`'s UTC midnight is inside `[start, end)`. Sub-day
   windows therefore emit a day's full aggregate only when that day's
   midnight lies inside the window, and otherwise zero rows — the exact
   daily-granularity honesty the facebook-ads design states.
5. **Ad group extraction is two-pass.** Because ad group reports require
   `campaignId`, phase 1 runs the campaigns report for the same time range
   with `options.includeRows=["EMPTY_METRICS"]` (Apps-only flag; cannot be
   combined with `groupBy`, which we never send) to enumerate **all**
   campaign ids — including campaigns with zero activity, so their ad groups
   are not missed. Phase 2 issues one `adgroups/query` per campaign id
   (filter `EQUALS`) per chunk, merging results. Alternatives considered:
   batching many ids into one filter array — rejected: the operator/value
   contract for multi-value equality is not documented, and one request per
   campaign is the verified shape; a separate campaigns-list endpoint —
   rejected: the report path keeps one API family and the same window.
6. **Pagination and ordering.** Each request sets `pagination {offset, pageSize:
   5000}` (documented maximum) and `sorting` on the entity id; the loop
   advances `offset` until collected rows reach the response's reported total
   or a page returns no rows. Rows of all chunks/pages are buffered, flattened
   to one row per (entity, day), sorted by (`event_date`, entity id) — a
   total order derived from the source itself — and flushed in 10,000-row
   batches (`_BATCH_ROWS` house constant). Because rows buffer before
   emission, a failure on any chunk aborts with zero batches.
7. **Spec-driven projection.** The request's `fields` list carries exactly
   the declared schema's columns per stream (`impressions`, `taps`,
   `localSpend`); parsing reads only declared keys. `localSpend.amount` is a
   JSON string parsed to `float64` next to its `localSpend.currency`
   string. A 200 payload whose row lacks a declared field raises naming
   stream and field before any batch; undeclared fields (`ttr`, `cpt`,
   breakdowns) are dropped, never read.
8. **Auth and config resolution.** Constructor `access_token` /
   `ad_account_id` / `time_zone` override `BALT_APPLE_ADS_ACCESS_TOKEN`,
   `BALT_APPLE_ADS_AD_ACCOUNT_ID`, `BALT_APPLE_ADS_TIME_ZONE`; missing
   required values raise naming the variable, an unknown time zone raises
   naming the variable (only `UTC`/`ORTZ` are accepted). Settings load
   through a `pydantic-settings` `BaseSettings` subclass whose field
   descriptions name each variable. Every request carries
   `Authorization: Bearer <token>` and `X-AP-Context: adAccountId=<id>`.
   The token is never minted or refreshed here (client-credentials JWT
   minting stays outside — Alternative considered: in-connector token
   exchange — rejected: needs a JWT/ES256 dependency, violating the
   dependency budget).
9. **Errors preserve context.** The response `error` field and HTTP status
   raise with status, endpoint, and the reported message (401 → invalid
   token; 429 → rate limited); a body missing the `result` envelope raises
   describing the parse failure. No partial batch is emitted from a failed
   chunk. 429s are surfaced, not retried (orchestrator retries).
10. **Schema and load shape.** Fixed module-level `StreamSpec`s in
    `schemas.py`: entity id/name strings (`campaign_id`/`campaign_name`;
    `ad_group_id`/`ad_group_name` plus parent `campaign_id`), `event_date`
    (`date32`, parsed from the granular/single-day `date`), `impressions`
    (`int64`), `taps` (`int64`), `local_spend` (`float64`), `currency`
    (`string`), `partition_by=("event_date",)`, default
    `write_mode="overwrite_partition"`. No `merge`/`primary_key` needed:
    rerunning a window replaces its partition.
11. **Transport seam and tests.** The connector calls an HTTP function
    passed to the constructor (`transport=...`), defaulting to stdlib
    `urllib.request`; tests inject fakes returning canned status/body pairs
    (facebook-ads Decision 2). `tests/test_apple_ads_connector.py` covers
    the five mandated cases through `assert_connector_contract` plus:
    boundary days kept/dropped per the half-open rule, >90-day chunking with
    no duplicated or dropped rows, the single-day no-granularity shape,
    two-pass campaign enumeration (including an inactive campaign),
    pagination to `totalResults`, envelope projection, config precedence and
    env-var naming, error translation, and batching at `_BATCH_ROWS = 2`.
    The contract gate registers an `_apple_ads_contract_case` factory in
    `_FACTORIES` of `tests/test_connector_contract_gate.py`, monkeypatching
    the transport seam so the canonical 2026-01-01T00:00Z–01:00Z window
    returns one spec-exact row per stream.
12. **Independent duplicate, by house precedent.** No shared base class, no
    cross-imports with any other connector package; window semantics come
    from `src/balt/contracts.py` unchanged.

## Risks / Trade-offs

- **Full-window buffering in memory**: required for the zero-batch
  validation guarantee and the deterministic sort — the same trade-off the
  kafka/valkey connectors accept, bounded by the orchestrator's window
  slicing.
- **Two-pass ad group extraction multiplies requests** (campaign pass +
  one per campaign per chunk). Accepted: correctness under the mandatory
  `campaignId` filter beats request count; windows are orchestrator-sized.
- **Granularity caps make very long windows multi-request**; a partial
  failure mid-sequence raises with zero batches (all-or-nothing), so a
  retry re-extracts the whole window idempotently.
- **Account-side restatements** (Apple adjusting delivered metrics) are not
  covered by determinism: re-extracting a closed window refreshes the
  partition under `overwrite_partition`; determinism covers identical
  sources, not vendor restatements.
- **`ORTZ` day boundaries vs the connector's UTC window contract**: with
  the default `UTC` this is moot; under `ORTZ`, `event_date` is an
  organization day while `ExtractWindow` stays UTC-scoped — documented in
  the README (same caveat class as facebook-ads' account time zone).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; new files only. The integrator
registers the contract-gate factory and archives the change.
