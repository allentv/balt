# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/google_search_console/`
  with the required layout — `__init__.py` (public re-exports only),
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py`
  holds the module-level fixed `pa.Schema`/`StreamSpec` for the single
  `search_analytics` stream (`event_date` date32 partition column from the
  `date` dimension, `query`/`page`/`country`/`device` strings, `clicks`/
  `impressions`/`ctr`/`position` float64, `partition_by=("event_date",)`,
  default `overwrite_partition`) and `connector.py` holds
  `GoogleSearchConsoleConnector` with a module docstring documenting the
  endpoint, auth, and env vars — verify all five files exist,
  `python -c "from balt.connectors.google_search_console import GoogleSearchConsoleConnector"`
  succeeds, and `StreamSpec` construction rejects a partition column absent
  from the schema
- [x] 1.2 Implement config resolution (constructor `site_url`/
  `access_token` override `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`/
  `BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`, loaded through the
  `GoogleSearchConsoleSettings` `BaseSettings` class whose field
  descriptions name each variable; missing value raises naming the
  variable), `streams()` declaring `search_analytics`, and unknown-stream
  lookup raising with the configured names — verify with tests: env used
  when constructor omits, constructor overrides env, missing config names
  the `BALT_...` variable, settings class constructs directly from env
  without the connector, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping
  (inclusive `startDate`/`endDate` in America/Los_Angeles, exact
  client-side `[start, end)` filter on each row's PT date-bucket start,
  bucket-to-window assignment), authentication with
  `BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL`/`BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN`
  (scope `webmasters.readonly`) and OAuth token acquisition/refresh
  explicitly out of scope, Google's quota for this API (1,200 QPM per site
  and per user, short-term/long-term load quotas surfacing as
  `quotaExceeded`, load grows with `page`/`query` grouping, and the
  documented "top rows" completeness caveat), the stream schema, an
  `## Environment variables` table (variable, purpose, required,
  constructor override), an `## API reference` section linking
  `https://developers.google.com/webmaster-tools/v1/searchanalytics/query`
  and `https://developers.google.com/webmaster-tools/limits`, and a usage
  example — verify: the README names the environment variables handled in
  task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
  (endpoint, stream, and layout introduced by this change) — verify: the
  changelog exists and its first entry describes the search-analytics
  stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
  `transport=` constructor arg) and request construction
  (`POST https://www.googleapis.com/webmasters/v3/sites/{percent-encoded-siteUrl}/searchAnalytics/query`,
  `Authorization: Bearer <token>`, body with `startDate`/`endDate` derived
  from the window's America/Los_Angeles calendar dates,
  `dimensions: ["date", "query", "page", "country", "device"]`,
  `rowLimit: 25000`, `startRow`) — verify with a test asserting the fake
  transport receives the expected URL (including encoded `sc-domain:` style
  site), Authorization header, and boundary dates derived from the window
- [x] 2.2 Implement `startRow` pagination until a page returns fewer than
  `rowLimit` rows, the client-side exact `[start, end)` filter on each
  row's PT date-bucket start (keep bucket start == start, drop bucket start
  == end), spec-driven parsing (a `keys` array misaligned with the declared
  dimensions or a field absent from every row raises before any batch;
  `responseAggregationType`/`metadata` dropped), and ordering by
  (`event_date`, `query`, `page`, `country`, `device`) ascending after
  collecting pages (batches of 10,000) — verify with tests: boundary rows
  at `start`/`end` kept/dropped, multiple pages emit all rows once in
  sorted order despite click-descending API order, declared-missing-field
  raises with zero batches
- [x] 2.3 Derive typed values: parse `date` keys (`YYYY-MM-DD`) into the
  `event_date` date32 partition column and `clicks`/`impressions`/`ctr`/
  `position` into `float64` — verify with a test: a row dated `2026-03-01`
  with `clicks: 3.0` emits the exact date and metric values in the batch

## 3. Error handling

- [x] 3.1 Raise actionable errors for Google API error bodies —
  `quotaExceeded` (403 load/QPM quota), invalid/missing-token errors
  (401/403), and other reported reasons — including the reported status,
  message, and reason — verify with tests: each failure mode raises the
  expected error type and message naming the reason
- [x] 3.2 Raise actionable errors for HTTP-level failures (non-JSON error
  bodies carry status, endpoint, and body snippet) and malformed JSON, with
  no partial batch emitted from a failed page — verify with tests: each
  failure mode raises the expected error type and zero batches are yielded

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_google_search_console_connector.py` with sanitized
  inline JSON fixtures and a fake transport covering the populated-window
  case via `assert_connector_contract(GoogleSearchConsoleConnector(...), window)`
  — verify: the contract test passes and returns the expected row count
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes
  with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window
  emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to a row payload
  leaves the stream unchanged, and a declared field (such as `position`)
  missing from every row raises with zero batches emitted — verify: both
  drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including
  `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta
  landed in `openspec/specs/connectors/google-search-console/spec.md`.
