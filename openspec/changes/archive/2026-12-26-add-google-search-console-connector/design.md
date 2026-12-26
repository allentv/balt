# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` dataclasses,
spec-driven projection per the `stream-schema-projection` capability,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against Google's Search Console API reference
(`https://developers.google.com/webmaster-tools/v1/searchanalytics/query`)
and usage-limits page (`https://developers.google.com/webmaster-tools/limits`):

- `POST https://www.googleapis.com/webmasters/v3/sites/{siteUrl}/searchAnalytics/query`
  with `siteUrl` percent-encoded (`https%3A%2F%2Fwww.example.com%2F`,
  `sc-domain%3Aexample.com`).
- Request body: `startDate`, `endDate` (required, `YYYY-MM-DD`, **both
  inclusive**, interpreted in **PT** (`America/Los_Angeles`, UTC-7/8)),
  `dimensions[]`, `type` (default `web`), `rowLimit` (1–25,000; default
  1,000), `startRow` (zero-based offset; past-the-end returns a successful
  empty page), `dataState` (default `final` — finalized data only).
- Response: `{rows: [{keys: [...], clicks, impressions, ctr, position}],
  responseAggregationType, metadata}`; `position` is not returned for some
  types (we use the default `web` type, where it is returned).
- Ordering: results are sorted by click count descending; grouped by `date`
  they sort by date ascending; ties are arbitrary. The API "is bounded by
  internal limitations and does not guarantee to return all data rows but
  rather top ones."
- Auth: OAuth2 bearer token, scopes `https://www.googleapis.com/auth/webmasters.readonly`
  or `.../webmasters`. Failures return Google's standard
  `{"error": {"code", "message", "status", "errors": [{reason, ...}]}}`
  body (e.g. reason `quotaExceeded`).
- Quota (official limits page): Search Analytics 1,200 QPM per site and
  1,200 QPM per user, plus short-term (10-minute) and long-term (1-day)
  load quotas that surface as `quotaExceeded`; per-project 40,000 QPM /
  30,000,000 QPD. Load grows with date-range span and with grouping or
  filtering by `page`/`query`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`search_analytics`) with exact half-open
  `[start, end)` selection over the API's PT calendar-date buckets,
  deterministic batch order, full `startRow` pagination.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Other Search Console endpoints (URL inspection, sitemaps, sites.list) and
  `dimensionFilterGroups`/`aggregationType`/`type` selection beyond the
  defaults (all fixed or omitted for determinism).
- Fresh/incomplete data (`dataState: all`) — omitted deliberately (Decision
  5).
- Automatic retry/backoff on `quotaExceeded` or 429 (the orchestrator
  retries; loads are idempotent under `overwrite_partition`).
- Minting or refreshing OAuth tokens inside the connector (the access token
  is supplied via env/constructor).
- Multiple sites per connector instance (single site via
  `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`; a sites binding can be added later
  if needed).

## Decisions

1. **stdlib `urllib.request` + `json`, injectable `transport=` seam.**
   Alternatives `requests`/`httpx` — rejected (core dependency rule);
   monkeypatching urllib — rejected (brittle). The site URL is
   percent-encoded with `urllib.parse.quote(site_url, safe="")` when the
   path is built.
2. **One stream, one site.** Constructor `site_url`/`access_token` bind the
   single `search_analytics` stream (declared unconditionally by
   `streams()`); `extract()` raises for any other stream name, listing the
   configured names (mirroring the postgres lookup error). Alternative:
   a `sites={"<stream>": "<site-url>"}` binding like slack's channels —
   deferred: the brief supplies the site via `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`,
   and one property per pipeline is the common case.
3. **Window → PT dates, then exact client-side re-filter.** `extract()`
   derives `startDate` = the `America/Los_Angeles` calendar date of
   `window.start` and `endDate` = the PT calendar date of `window.end`
   (both inclusive at the API; `startDate <= endDate` always holds, so the
   required one-or-more-day range is satisfied) using stdlib `zoneinfo`.
   Because a PT day-boundary differs from UTC by 7–8 hours, each row's
   date-bucket start instant (midnight PT) is re-checked against
   `[start, end)` while building rows: the connector emits exactly the rows
   whose bucket start falls in the window, so consecutive windows emit every
   date bucket exactly once and the half-open contract holds on row
   timestamps. Alternative: filter on date strings only — rejected: it
   cannot express exact UTC-window semantics across the PT/UTC offset.
4. **Fixed dimensions, fixed schema.** The request always groups by
   `["date", "query", "page", "country", "device"]`; `date` becomes the
   `event_date` `date32` column (the source's PT calendar date — the
   partition column, documented as PT, not UTC-derived), the other keys map
   to `query`/`page`/`country`/`device` strings, and `clicks`,
   `impressions`, `ctr`, `position` parse to nullable `float64`.
   `responseAggregationType`, `metadata`, and `valueLabel`-style extras are
   never read. Alternative: user-supplied dimensions — rejected: stream
   schemas must be fixed per `StreamSpec`.
5. **`dataState` omitted (finalized data only).** Default behavior excludes
   still-processing rows, so historical backfills are stable; recent windows
   pick up fresh data when re-extracted after finalization. Alternative:
   `dataState: all` — rejected: rows can change noticeably after the fact,
   and the `first_incomplete_date` caveat adds state we would have to model.
6. **Pagination and ordering.** `rowLimit` is set to 25,000 (API maximum)
   to keep windows in as few requests as possible, `startRow` advances by
   the requested limit until a short/empty page returns; rows are collected,
   sorted by (`event_date`, `query`, `page`, `country`, `device`)
   ascending — neutralizing the API's click-descending/arbitrary-tie order —
   and emitted in batches of 10,000 (postgres `_BATCH_ROWS`).
7. **Spec-driven projection.** A row's `keys` must align with the declared
   dimensions (fewer entries raises naming the stream and dimension before
   any batch); a declared field absent from every row raises likewise; a
   field absent from an individual row emits NULL. Undeclared response
   fields are dropped.
8. **Auth and config resolution.** Constructor `site_url`/`access_token`
   override `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`/
   `BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`; environment loading goes
   through a `pydantic-settings` `BaseSettings` subclass
   (`GoogleSearchConsoleSettings`) whose field descriptions name each
   variable; missing values raise naming the variable. `Authorization:
   Bearer <token>`; token acquisition/refresh are out of scope (keeps the
   connector stdlib-only).
9. **Errors preserve context.** Google's `error.status`/`message` plus any
   `errors[].reason` (e.g. `quotaExceeded`, `invalid`, `authError`) is
   surfaced with HTTP status and endpoint; non-JSON bodies raise with status
   and body snippet; malformed JSON raises with parse context. No partial
   batch is emitted from a failed page.
10. **Package layout.** `src/balt/connectors/google_search_console/` keeps
    `__init__.py` import-only: it re-exports `GoogleSearchConsoleConnector`
    and the declared `StreamSpec`. `schemas.py` holds the fixed schema,
    `connector.py` holds transport, window mapping, pagination, ordering,
    and error handling, `README.md` documents the endpoint, auth,
    environment variables, quota behavior, stream schema, and a usage
    example, and `CHANGELOG.md` tracks connector revisions. Alternative:
    folding the implementation into `__init__.py` — rejected: the required
    layout separates imports, implementation, and docs.

## Risks / Trade-offs

- [PT date buckets vs UTC windows] → the exact client-side filter on the
  bucket start instant (Decision 3) keeps the contract precise; the README
  documents that a row's PT day extends 7–8 hours past UTC midnight and is
  assigned to the window containing its start.
- [API returns "top rows", not guaranteed complete results] → unavoidable
  source-side limitation; grouping by the declared dimensions and paging
  with `startRow` collects everything the API will serve for the window,
  and the README documents the caveat.
- [`page`+`query` grouping is the most expensive query load] → windows are
  small (orchestrator slices daily) and `rowLimit` 25,000 minimizes request
  count; `quotaExceeded` fails fast with the quota context and the
  orchestrator retries idempotently.
- [Tie-order instability across paged requests could shift rows] → all
  pages of a window are collected before emission and sorted client-side
  (Decision 6); the risk is limited to source-side row capping.
- [Source changes a dimension or omits `position`] → declared-missing-field
  raises with zero batches, per `stream-schema-projection`.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to
  day boundaries.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, PT-date window mapping, single-site binding, and auth
boundaries are settled above.
