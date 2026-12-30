# Changelog — Auth0 connector

Notable changes to `balt.connectors.auth0`, newest first.

## [Unreleased]

### Added

- Initial `Auth0Connector`: fixed-schema `users` (`created_at`-windowed) and
  `logs` (`date`-windowed) streams declared in `schemas.py`, client-credentials
  token exchange (`BALT_AUTH0_DOMAIN` / `BALT_AUTH0_CLIENT_ID` /
  `BALT_AUTH0_CLIENT_SECRET`, constructor-first), Lucene range pre-filter with
  exact half-open client-side re-checking, `per_page=100` offset pagination with
  the 1,000-result cap split (proactive and reactive, depth 32), deterministic
  `(time, id)` ordering in 10,000-row batches, actionable rate-limit/auth/failure
  errors with no in-process retry, and page-level schema-drift detection —
  stdlib HTTP behind an injectable `transport=` seam, no extra dependency.
  Tests in `tests/test_auth0_connector.py`, contract case in
  `tests/contract_cases/auth0.py`.
