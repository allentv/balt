# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). This change follows
the archived HTTP-SaaS pattern (facebook-ads, x-ads): module-level frozen
`StreamSpec` constants in `schemas.py`, a `pydantic-settings` settings class
for `BALT_*` environment variables, stdlib `urllib` transport behind an
injectable seam, exact client-side half-open filtering over inclusive API
bounds, deterministic ordering, and `assert_connector_contract` coverage.
Core dependencies are pyarrow and pydantic-settings, so HTTP stays
standard-library.

API facts verified against LinkedIn's docs (2026-12-26):

- All advertising performance reads go through **Ad Analytics**:
  `GET https://api.linkedin.com/rest/adAnalytics` with `q=analytics` (single
  `pivot`: `ACCOUNT`, `CAMPAIGN_GROUP`, `CAMPAIGN`, `CREATIVE`, or a
  demographic pivot), `timeGranularity` (`ALL`, `DAILY`, `MONTHLY`, `YEARLY`
  — there is no `WEEKLY`), a `dateRange` finder expression
  `(start:(year:Y,month:M,day:D),end:(...))`, `accounts=List(urn:li:sponsoredAccount:...)`
  for scoping, and `fields` (up to 20 comma-separated names; omitting it
  yields only `impressions` and `clicks`)
  (https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting).
- Required headers: `Authorization: Bearer`, `LinkedIn-Version: YYYYMM`
  (Marketing versioning; current Marketing version 202601, sunset announced
  2027-01-15, so the pin is configurable), and
  `X-Restli-Protocol-Version: 2.0.0`
  (https://learn.microsoft.com/en-us/linkedin/marketing/versioning).
- **No pagination:** "The `adAnalytics` endpoint currently does not support
  pagination", and responses are "capped at 15,000 elements"; beyond that,
  shard the query (same reporting page). Rows come back under `elements`
  with a `paging` block that must not be relied on for cursoring.
- Row shape for `timeGranularity=DAILY`: each element carries its own
  `dateRange` (start/end as `{year, month, day}`), `pivotValues` (the
  entity URNs, e.g. `urn:li:sponsoredCampaign:…`), and the requested metric
  fields (e.g. `impressions`, `clicks`, `costInLocalCurrency`)
  — same page, plus the Postman network mirror of the reference
  (https://www.postman.com/linkedin-developer-apis/linkedin-marketing-solutions-versioned-apis/documentation/ca1brak/reporting-roi).
- Errors arrive as HTTP 4xx with a JSON body carrying `status` and
  `message` (401 for expired/invalid tokens); an empty result set is
  returned as an empty `elements` array, which means "no activity or no
  read access" (same reporting page).
- Daily performance data (account/campaign/creative pivots) is retained 10
  years, so historical windows resolve without special handling (same
  reporting page).

**Assumptions recorded explicitly:** (a) `dateRange` bounds are inclusive on
the API side — correctness never depends on it, because every row is
re-checked client-side against the half-open window; (b) `fields` names
`dateRange` and `pivotValues` alongside metrics so elements always carry
them; (c) `costInLocalCurrency` is a floating-point value; (d) entities with
no activity on a day simply produce no element for that day.

## Goals / Non-Goals

**Goals:**

- A `LinkedInAdsConnector` with `name = "linkedin-ads"` and two fixed-schema
  daily streams (`campaigns`, `creatives`) windowed on each row's day,
  exact half-open `[start, end)` row selection, deterministic ascending
  order.
- Honest handling of the endpoint's documented shape: one request, no
  pagination, a hard 15,000-element cap that raises instead of truncating.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Entity-name enrichment (campaign/group/creative names come from the
  marketing management endpoints — `pivotValues` URNs are the identity here;
  names join downstream by URN).
- Demographic pivots, `q=statistics` multi-pivot queries, `attributedRevenueMetrics`,
  `WEEKLY` aggregation (there is none — bucket daily rows downstream),
  `ALL`/`MONTHLY`/`YEARLY` granularity, conversion/audience APIs, and
  campaign management (writes).
- OAuth token exchange or refresh inside the connector; automatic
  retry/backoff on 429 (the orchestrator retries; loads are idempotent via
  `overwrite_partition`).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.**
   Alternatives considered: `requests`/`httpx` — rejected (core dependency
   rule allows no HTTP libraries); the official `linkedin-sdk` community
   package — rejected (unmaintained surface, adds a dependency for one GET
   finder; ADR 0003 would only justify an SDK that materially helps, and
   this request is a query-string GET with three headers).
2. **Injectable transport seam.** The connector calls an HTTP function
   passed to the constructor (`transport=...`), defaulting to the stdlib
   implementation; tests inject fakes returning canned status/body pairs.
   Alternative: monkeypatching urllib — rejected (brittle).
3. **Stream ↔ pivot binding.** Two fixed streams: `campaigns`
   (`pivot=CAMPAIGN`) and `creatives` (`pivot=CREATIVE`), each with its own
   declared `StreamSpec`; `extract()` resolves the pivot from the requested
   stream (unknown stream → error listing declared names). Every request
   also carries `q=analytics`, `timeGranularity=DAILY`,
   `accounts=List(<configured URN>)`, and `fields` mirroring the declared
   schema (`impressions`, `clicks`, `costInLocalCurrency`, `dateRange`,
   `pivotValues`). Alternative: a constructor-configured pivot — rejected:
   stream names double as dataset names, so granularity and row shape must
   be fixed per stream.
4. **Window → `dateRange`, one request per stream per extract.** Bounds
   derive only from `ExtractWindow` (never wall clock): the request carries
   inclusive dates from `date(window.start)` through `date(window.end)`
   (over-fetching at most one boundary day), and every element is re-checked
   client-side — a row is emitted iff its day's UTC midnight is inside
   `[start, end)`. Sub-day windows within one day therefore yield zero rows,
   and a window ending mid-day includes only days whose midnight precedes
   it; the daily-granularity honesty matches facebook-ads Decision 3. There
   is no chunking need: the endpoint takes the whole range in one request,
   bounded instead by the element cap (Decision 5).
5. **The cap raises; it never truncates.** `adAnalytics` does not paginate
   and caps responses at 15,000 elements. The connector therefore issues a
   single request per stream per extract, and if `elements` reaches the
   documented cap it raises an actionable error naming the stream, the
   observed count, and the remedy (shorter window) with **zero batches** —
   silent truncation would corrupt idempotent loads. Alternatives
   considered: sharding by date range inside the connector — rejected for
   now: the cap is only reachable with very wide windows × many entities,
   and an explicit error keeps the implementation honest; callers slice
   windows at the orchestrator. Absent days are simply absent elements —
   zero-filled rows are never synthesized (that would fabricate data).
6. **Deterministic order.** Elements arrive in endpoint order (unspecified),
   so rows are buffered, sorted by (`date`, entity URN from `pivotValues`)
   — a total order derived from the source itself — and flushed in
   10,000-row batches (`_BATCH_ROWS` house constant). Because rows buffer
   before emission, a cap/error failure aborts with zero batches. Identical
   source ⇒ identical batches (the idempotency contract); reconciliation on
   change happens downstream via `overwrite_partition`.
7. **Spec-driven projection.** Parsing reads only declared keys; undeclared
   response fields never widen the schema. A successful element missing a
   declared field raises naming stream and field before any batch. The row
   identity column `pivot_values` is emitted as a **string** — the
   response's `pivotValues` list joined deterministically (comma-separated)
   — so single-element lists round-trip exactly and multi-valued pivots
   never collapse silently. `date` (`date32`) is derived from
   `dateRange.start`.
8. **Auth and config resolution.** Constructor `access_token` /
   `account_urn` / `api_version` override `BALT_LINKEDIN_ADS_ACCESS_TOKEN`,
   `BALT_LINKEDIN_ADS_ACCOUNT_URN`, `BALT_LINKEDIN_ADS_API_VERSION`
   (default `202601`); missing required values raise naming the variable,
   and a malformed account URN raises naming the variable and the expected
   `urn:li:sponsoredAccount:<id>` shape. Settings load through a
   `pydantic-settings` `BaseSettings` subclass whose field descriptions name
   each variable. Every request carries `Authorization: Bearer`, the
   `LinkedIn-Version` header, and `X-Restli-Protocol-Version: 2.0.0`; the
   query string is built with `urllib.parse.urlencode` so the parenthesized
   `dateRange`/`List(...)` expressions are correctly encoded. The token is
   never minted or refreshed here.
9. **Errors preserve context.** Non-2xx responses raise chained
   `ConnectionError("linkedin ads request failed: <status> …")` including the
   parsed `message` when present (401 → invalid/expired token, 429 → rate
   limited) with the original response preserved for diagnosis; a 200 body
   without an `elements` array raises describing the parse failure. No
   partial batch is emitted from a failed request.
10. **Schema and load shape.** Fixed module-level `StreamSpec`s in
    `schemas.py`: `date` (`date32`, window/partition column), `pivot_values`
    (`string`), `impressions` (`int64`), `clicks` (`int64`),
    `cost_in_local_currency` (`float64`), `partition_by=("date",)`, default
    `write_mode="overwrite_partition"`. No `merge`/`primary_key` needed:
    rerunning a window replaces its partition.
11. **Package layout.** `src/balt/connectors/linkedin_ads/` with
    `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
    `README.md`, `CHANGELOG.md` — the required house layout; the contract
    gate discovers `LinkedInAdsConnector` structurally.
12. **Tests fake the transport at one seam.**
    `tests/test_linkedin_ads_connector.py` covers the five mandated cases
    through `assert_connector_contract` plus: boundary days kept/dropped per
    the half-open rule, stream→pivot binding (each stream's URL carries its
    own `pivot` and `fields`), URL encoding of `dateRange`, header/version
    propagation, cap-at-15,000 raising with zero batches, absent-day
    non-synthesis, config precedence and env-var naming, error translation,
    deterministic ordering under shuffled elements, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_linkedin_ads_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the transport
    seam so the canonical 2026-01-01T00:00Z–01:00Z window returns one
    spec-exact row per stream.
13. **Independent duplicate, by house precedent.** No shared base class, no
    cross-imports with any other connector package; window semantics come
    from `src/balt/contracts.py` unchanged.

## Risks / Trade-offs

- **Full-window buffering in memory**: required for the zero-batch cap
  guarantee and the deterministic sort — bounded by the orchestrator's
  window slicing; the 15,000-element ceiling bounds a single response
  anyway.
- **Raising on the cap instead of auto-sharding** trades convenience for
  honesty: a wide window fails loudly with a remedy instead of silently
  splitting (a split could hide a partial source). Operators slice windows.
- **`LinkedIn-Version` pins sunset** (202601 sunsets 2027-01-15): the
  default lives in one settings field, so a bump is a one-line change; the
  README documents that the pin is operator-configurable.
- **URN-only identity (no names)**: downstream joins by URN are required
  for human-readable labels. Accepted: name enrichment would pull in the
  management endpoints and their own versioning/permissions surface.
- **Metric availability varies by pivot and product** (`fields` may omit a
  metric for some rows): a declared field missing from a returned element
  raises with zero batches per `stream-schema-projection` — strict, but
  never silently null-filled.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; new files only. The integrator
registers the contract-gate factory and archives the change.
