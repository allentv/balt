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

API facts verified against Meta's Instagram Platform docs (2026-12-26):

- Account insights: `GET
  https://graph.facebook.com/v27.0/<INSTAGRAM_ACCOUNT_ID>/insights?metric=…&period=…&metric_type=…&since=…&until=…`;
  `metric` and `period` are required; **latest version is v27.0**; the
  account id is the app user's Instagram professional (business or creator)
  account
  (https://developers.facebook.com/docs/instagram-platform/api-reference/instagram-user/insights).
- Range semantics: `since`/`until` are UNIX timestamps and "the API will
  only include data created within this range (**inclusive**)"; if omitted,
  the API looks back 24 hours — so the connector always sends both, derived
  from `ExtractWindow`
  (same page).
- `metric_type=time_series` aggregates by period; `period=day` yields one
  value per day. Metrics whose documented `Metric Type` column includes
  `time_series` for `period=day` are **`reach`**, **`viewers`**,
  **`active_follower_count`**, **`follower_count`**, and (deprecated since
  v22.0) `impressions`; `profile_views`, `views`, `total_views`,
  `accounts_engaged`, etc. are `total_value`-only and would error under
  `time_series` (same page's Metrics table).
- Time-series responses are `data[]` entries with `name`, `period`, and a
  `values` array of `{value, end_time}` where `end_time` is an ISO 8601
  timestamp with offset (documented example `2022-08-01T07:00:00+0000` —
  i.e. the period close expressed in UTC); `metric_type=total_value`
  responses instead carry `total_value`/`breakdowns` (same page, Response
  section).
- Empty-data semantics: "If insights data you are requesting does not exist
  or is currently unavailable, the API will return an **empty data set
  instead of `0`**"; metric-specific availability rules: `active_follower_count`
  data starts 2026-07-07 and several follower metrics need ≥ 100 followers;
  `viewers` data is kept 200 days; `follower_count` only the last 30 days;
  data can be delayed up to 48 hours (same page, Limitations table).
- Media edge: `GET /v27.0/<INSTAGRAM_ACCOUNT_ID>/media?fields=…&since=…&until=…&limit=…`
  — explicit `fields` required (IDs only otherwise), `since`/`until` are
  Unix timestamp time-based pagination, cursor pagination via
  `paging.next`, maximum 10,000 most recently created media, no stories;
  `timestamp` is ISO 8601 UTC; `like_count` is omitted when the owner hides
  likes and `media_url` may be omitted for videos with copyrighted audio
  (https://developers.facebook.com/docs/instagram-platform/instagram-graph-api/reference/ig-user/media/).
- Permissions for the Facebook Login flavor used here: `instagram_basic` +
  `instagram_manage_insights` (plus `pages_read_engagement` when the app
  user's Page role requires it); auth is `Authorization: Bearer <token>`
  (insights page, Requirements table). Graph errors return
  `{"error": {"message", "type", "code", …}}`, code 190 = invalid/expired
  token (https://developers.facebook.com/docs/graph-api/guides/error-handling).

**Assumptions recorded explicitly:** (a) `values[].end_time` is the period
close in UTC for `period=day` rows, so the row's window anchor is that
timestamp (documented example above); (b) a metric omitted from a
successful `data` array means "no data for the range" (the documented
empty-data-set behavior), not a projection failure; (c) `value` entries are
JSON integers for the chosen metrics.

## Goals / Non-Goals

**Goals:**

- An `InstagramConnector` with `name = "instagram"` and two fixed-schema
  streams: long-format daily `account_insights` (fixed metric set
  `reach`, `viewers`, `active_follower_count`) and `media` post metadata,
  both windowed exactly half-open on their row timestamp, deterministic
  ascending order.
- Faithful empty-data handling: unavailable metrics produce no rows, never
  zeros or NULLs; malformed entries still fail loudly with zero batches.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Media-level insights (`GET /<media-id>/insights` per post), breakdowns
  (`breakdown=…`), `metric_type=total_value` aggregates, non-`day` periods
  (`week`, `days_28`, `month`, `lifetime`), demographic metrics, and
  `metric_type`-`total_value`-only metrics such as `profile_views` — the
  fixed stream schema names the time-series metrics only.
- Stories (not on the media edge), hashtag/business discovery endpoints,
  comments, and any write; OAuth token exchange or refresh inside the
  connector; automatic retry/backoff on rate limits (the orchestrator
  retries; loads are idempotent via `overwrite_partition`).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.**
   Alternatives considered: `requests`/`httpx` — rejected (core dependency
   rule allows no HTTP libraries); `pyfacebook` or the Instagram
   business SDKs — rejected (vendor SDK outside the dependency budget; ADR
   0003 would allow a lazily imported optional extra, but two simple GET
   endpoints do not justify one — there is nothing to wrap).
2. **Injectable transport seam.** The connector calls an HTTP function
   passed to the constructor (`transport=...`), defaulting to the stdlib
   implementation; tests inject fakes returning canned status/body pairs.
   Alternative: monkeypatching urllib — rejected (brittle).
3. **Stream ↔ edge binding.**
   - `account_insights` → `GET /<ig-account-id>/insights` with
     `period=day`, `metric_type=time_series`,
     `metric=reach,viewers,active_follower_count`, and `since`/`until` =
     `int(window.start.timestamp())` / `int(window.end.timestamp())`.
     The response is **reshaped to long format**: one row per
     (`metric`, `end_time`) with `value` as `int64`. Alternative: wide
     rows (one per day with a column per metric) — rejected: a metric
     with no data for a day would force a NULL-filled column, which the
     contract forbids; long format lets absence be absence. The fixed
     metric set was chosen from the Metrics table as exactly the `day`
     metrics supporting `time_series` with open-ended availability
     (`reach`, `viewers`, `active_follower_count`); `follower_count` is
     excluded because it only holds the last 30 days, and
     `impressions` because it is deprecated for v22.0+.
   - `media` → `GET /<ig-account-id>/media` with
     `fields=id,caption,media_type,permalink,timestamp` (nullable where
     the source may omit: `caption`, `permalink`), window-derived
     `since`/`until`, and `limit` at the page cap; `paging.next` followed
     until absent. `like_count`/`media_url` are deliberately **not**
     declared: their documented omission quirks would otherwise make
     normal responses look like schema drift.
   `extract()` resolves the edge from the requested stream (unknown stream
   → error listing declared names).
4. **Window → exact client-side half-open filter over inclusive API
   bounds.** Bounds derive only from `ExtractWindow` (never wall clock).
   The request's `since`/`until` may include a value exactly at
   `window.end` (inclusive API), so every returned row is re-checked:
   emitted iff `start <= timestamp < end` — `account_insights` rows keyed
   on `end_time` (the period close), `media` rows on `timestamp`. A value
   exactly at `window.start` is emitted; exactly at `window.end` belongs
   to the next window. Because rows are anchored at period close, a UTC-day
   window `[D 00:00, D+1 00:00)` captures the account-local day whose
   close falls inside it — documented in the README with the account
   time-zone caveat (the same honesty class as facebook-ads' `date_start`
   anchoring).
5. **Empty data is absence, not failure.** A requested metric missing from
   a successful `data` array, or present with an empty `values` array,
   yields zero rows for that metric — this is what makes zero-row windows
   (a hard contract requirement) and pre-`active_follower_count`-availability
   ranges succeed instead of raising. In contrast, a `values` entry that
   exists but lacks `value` or `end_time`, or a `data` entry lacking
   `values` entirely when other metrics returned values, is a malformed
   payload: raise naming stream and field with zero batches. This keeps the
   house "declared column missing ⇒ raise, never NULL-filled" rule intact
   (no row is ever synthesized) while honoring Meta's documented
   empty-set-not-zero behavior. Alternative: treat whole-metric absence as
   drift and raise — rejected: it would make every legitimately empty
   window an error, contradicting the zero-row requirement.
6. **Pagination, ordering, batching.** Pages buffer; insights rows sort by
   (`period_end`, `metric`), media rows by (`timestamp`, `id`) — total
   orders derived from the source — and flush in 10,000-row batches
   (`_BATCH_ROWS` house constant). A failure on any page aborts with zero
   batches. Metrics are requested in one call so a single response covers
   the fixed set (fewer round trips, one failure domain).
7. **Spec-driven projection.** The `fields` parameter on the media edge
   mirrors the declared schema exactly; insights parsing reads only
   `name`/`values[].value`/`values[].end_time` from each `data` entry
   (the `metric` column comes from the response's own `name`, which is
   cross-checked against the declared metric set — an undeclared metric
   name in the response is dropped, never emitted). Declared fields absent
   from a returned row raise naming stream and field before any batch.
8. **Auth and config resolution.** Constructor `access_token` /
   `account_id` override `BALT_INSTAGRAM_ACCESS_TOKEN` /
   `BALT_INSTAGRAM_ACCOUNT_ID`; missing values raise naming the variable.
   The Graph version is pinned `v27.0` in one module constant (no
   per-request negotiation). Settings load through a `pydantic-settings`
   `BaseSettings` subclass whose field descriptions name each variable.
   Every request carries `Authorization: Bearer <token>`; the token is
   never minted or refreshed here (the Instagram Login / Facebook Login
   system-user token is provisioned outside).
9. **Errors preserve context.** Graph `error` objects raise with type, code,
   and message (e.g. `OAuthException` 190; unsupported metric for the login
   type); HTTP-level failures raise with status, endpoint, and body
   snippet; a body without the expected `data` array raises describing the
   parse failure. No partial batch is emitted from a failed page.
10. **Schema and load shape.** Fixed module-level `StreamSpec`s in
    `schemas.py`:
    - `account_insights`: `metric` (`string`), `value` (`int64`),
      `period_end` (`timestamp[us, tz="UTC"]` — window column), derived
      `event_date` (`date32`, UTC date of `period_end`);
    - `media`: `id` (`string`), `caption` (`string`, nullable),
      `media_type` (`string`), `permalink` (`string`, nullable),
      `timestamp` (`timestamp[us, tz="UTC"]` — window column), derived
      `event_date` (`date32`).
    Both use `partition_by=("event_date",)` with the default
    `write_mode="overwrite_partition"`; no `merge`/`primary_key` needed:
    rerunning a window replaces its partition.
11. **Package layout.** `src/balt/connectors/instagram/` with
    `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
    `README.md`, `CHANGELOG.md` — the required house layout; `README.md`
    documents the period-close anchoring, the ≥100-follower and metric
    availability caveats, and the 48-hour data delay. The contract gate
    discovers `InstagramConnector` structurally.
12. **Tests fake the transport at one seam.**
    `tests/test_instagram_connector.py` covers the five mandated cases
    through `assert_connector_contract` plus: boundary timestamps
    kept/dropped per the half-open rule, edge binding per stream,
    long-format reshaping across two metrics, empty-data semantics
    (metric omitted ⇒ zero rows for it, no raise; empty `data` ⇒ zero
    batches), malformed value entry raising with zero batches, multi-page
    media scans, `since`/`until` derived from the window (historical
    window independent of wall clock), config precedence and env-var
    naming, error translation (code 190, HTTP failure, malformed payload),
    deterministic ordering under shuffled values/pages, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers an
    `_instagram_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the transport
    seam so the canonical 2026-01-01T00:00Z–01:00Z window returns one
    spec-exact row per stream.
13. **Independent duplicate, by house precedent.** No shared base class, no
    cross-imports with any other connector package; window semantics come
    from `src/balt/contracts.py` unchanged.

## Risks / Trade-offs

- **Period-close anchoring vs. calendar intuition**: an account-local day
  lands in the UTC window that contains its close (for a UTC-8 account,
  local day D closes at D+1 08:00Z). Documented in the README with
  examples; deterministic either way. Alternative: re-anchor rows to the
  local day's midnight — rejected: impossible without knowing the
  account's time zone, which the API does not report.
- **Metric availability varies by account and date** (`≥100 followers`,
  `active_follower_count` starting 2026-07-07, 200-day `viewers` retention,
  48-hour delay): absence yields zero rows for that metric (Decision 5);
  operators backfill windows only after data lands — the README states the
  delay.
- **Long format makes downstream queries pivot-heavy** (`GROUP BY day`
  over `metric`): accepted — the alternative silently NULL-fills, which
  the contract forbids.
- **The 10,000-media edge cap** bounds how far back a `media` window can
  reach on very large accounts; `since`/`until` keeps requests inside the
  window so the cap only bites on accounts with >10k posts inside one
  window — documented.
- **Full-window buffering in memory**: required for the zero-batch
  validation guarantee and the deterministic sort — bounded by the
  orchestrator's window slicing.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; new files only. The integrator
registers the contract-gate factory and archives the change.
