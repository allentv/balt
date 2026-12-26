# Proposal

## Why

Search performance data (queries, pages, clicks, impressions) is a standard
part of marketing and content analytics, and teams want it joined with the
rest of their lakehouse tables; balt has no Google source, so Search Console
data stops in its UI and CSV exports. This change adds the Google Search
Console connector on the Search Analytics query endpoint, the API built for
exactly this data.

## What Changes

- New connector package `src/balt/connectors/google_search_console/` with
  the standard connector layout: `__init__.py` for public imports,
  implementation modules (`schemas.py`, `connector.py`), `README.md`
  documenting the connector, and `CHANGELOG.md` tracking revisions;
  `__init__.py` exports `GoogleSearchConsoleConnector`, implementing the
  structural Connector protocol.
- One stream, `search_analytics`, extracted from
  `POST https://www.googleapis.com/webmasters/v3/sites/{siteUrl}/searchAnalytics/query`
  with `startDate`/`endDate` derived solely from the window (converted to
  the API's America/Los_Angeles calendar dates, where both ends are
  inclusive) and grouped by the declared dimensions
  `["date", "query", "page", "country", "device"]`; the exact half-open
  `[start, end)` interval is re-enforced client-side on each row's date-bucket
  start instant during batch construction.
- Pagination via `rowLimit` (25,000, the API maximum) and `startRow`
  offsets; the API returns rows in click-descending/arbitrary tie order, so
  rows are sorted deterministically by (`event_date`, `query`, `page`,
  `country`, `device`) before batching.
- Fixed, explicit `pa.Schema` (the `date` dimension becomes `event_date`, a
  `date32` partition column carrying the source's PT calendar date; metrics
  `clicks`, `impressions`, `ctr`, `position` as `float64`); responses are
  projected to exactly the declared fields.
- Configuration via constructor arguments falling back to
  `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL` and
  `BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`, loaded through a
  `pydantic-settings` `BaseSettings` class
  (`GoogleSearchConsoleSettings`); HTTP via the standard library behind the
  `transport=` seam. The OAuth access token (scope
  `https://www.googleapis.com/auth/webmasters.readonly`) is supplied via
  env/constructor — token acquisition and refresh are documented as out of
  scope.
- README documents Google's quota for this API (Search Analytics: 1,200
  QPM per site and per user plus short-term/long-term load quotas surfacing
  as `quotaExceeded`, and the API's documented "top rows" caveat) and that
  token refresh is out of scope.
- Unit tests in `tests/test_google_search_console_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases.

## Capabilities

### New Capabilities

- `connectors/google-search-console`: window-bounded extraction of Search
  Console search-analytics rows as a fixed-schema stream, covering window
  semantics (including PT-date request mapping and exact half-open
  enforcement), pagination, projection/schema drift, configuration,
  deterministic ordering, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it
  adds no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature
  release covers the in-flight connector changes at release time.
- **Code**: new files only — `src/balt/connectors/google_search_console/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_google_search_console_connector.py`. `contracts.py`,
  `testing.py`, and the writers are untouched; the contract gate discovers
  the connector automatically.
- **Dependencies**: none added — pyarrow and pydantic-settings only; HTTP
  stays standard library (PT date conversion uses stdlib `zoneinfo`).
- **Assumptions**: "Google Play + Google Search Console" is delivered as two
  separate connectors (this is the Search Console half); a single site/property
  per connector instance via `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`
  (multi-site binding is future work); OAuth token acquisition and refresh
  stay outside the connector.
