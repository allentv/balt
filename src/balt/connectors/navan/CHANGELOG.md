# Changelog — Navan connector

Notable changes to `balt.connectors.navan`, newest first.

## [Unreleased]

### Added

- Initial implementation: `NavanConnector` with the fixed `transactions` and
  `audit_logs` streams from the Navan Expense API — OAuth 2.0
  client-credentials configuration over `BALT_NAVAN_CLIENT_ID`,
  `BALT_NAVAN_CLIENT_SECRET`, and `BALT_NAVAN_REGION` (US/EU, `X-ta-region=EU`
  header, region-specific token host), stdlib `urllib` transport behind a
  `transport=` seam, ±1-day-padded `transaction_date` pre-filters with
  deterministic ≤90-day slicing (API caps date ranges at 93 days), verbatim
  `from`/`to` bounds with ≤30-day slicing for `audit-logs` (API caps ranges
  at 31 days), keyset `cursor` pagination to exhaustion, exact client-side
  half-open window re-checks, per-page declared-column drift checks with
  zero-batch failure, deterministic `(time field, id)` ordering and
  10,000-row batches, plus actionable failure translation (401/403/429/400
  with `ta-request-uuid`, no in-process retry) and the five-case test suite
  in `tests/test_navan_connector.py`.
