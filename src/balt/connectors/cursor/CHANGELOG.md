# Changelog — Cursor connector

Notable changes to `balt.connectors.cursor`, newest first.

## [Unreleased]

### Added

- Initial implementation of the Cursor Team Admin API connector:
  `CursorConnector` with the fixed `daily_usage`
  (`POST /teams/daily-usage-data`) and `audit_logs`
  (`GET /teams/audit-logs`) streams, window-bounded half-open extraction
  on `date`/`timestamp` with exact client-side re-checks, 30-day range
  chunking, sequential `page`/`pageSize` pagination, canonical-JSON
  `event_data`, deterministic `(time, id)` ordering and 10,000-row
  batches, HTTP Basic auth via `BALT_CURSOR_API_KEY`
  (constructor-first), stdlib `urllib` behind the `transport=` seam,
  actionable 401/403/429 (with `Retry-After`) and chained
  `ConnectionError` translation with no in-process retry, schema-drift
  rules (undeclared fields dropped, declared column missing from a page
  raises with zero batches), the five-case test suite in
  `tests/test_cursor_connector.py`, and the contract-gate factory in
  `tests/contract_cases/cursor.py`. No new dependency; no
  `balt-etl[cursor]` extra.