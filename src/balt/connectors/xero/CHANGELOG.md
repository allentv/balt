# Changelog — Xero connector

Notable changes to `balt.connectors.xero`, newest first.

## [Unreleased]

### Added

- Initial `XeroConnector`: three fixed streams (`invoices`, `contacts`,
  `payments`) extracted from the Xero Accounting API with half-open UTC
  windows on `UpdatedDateUTC`, a `where=UpdatedDateUTC>=DateTime(…)` pre-filter
  widened by one day per side plus the authoritative client-side re-check,
  deterministic `page`/`pageSize=100` pagination and `(UpdatedDateUTC, id)`
  batch order, refresh-token authentication over `BALT_XERO_CLIENT_ID` /
  `BALT_XERO_CLIENT_SECRET` / `BALT_XERO_TENANT_ID` /
  `BALT_XERO_REFRESH_TOKEN_FILE` with atomic rotation persistence, stdlib-only
  HTTP behind an injectable `transport=` seam (no extra dependency), and
  actionable failure translation (401/403, 429 rate-limit headers, chained
  connection errors) with no in-process retry. See `README.md` for the stream
  schemas and operational contract.