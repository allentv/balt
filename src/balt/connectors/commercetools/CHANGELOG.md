# Changelog — Commercetools connector

Notable changes to `balt.connectors.commercetools`, newest first.

## [Unreleased]

### Added

- Initial implementation: `CommercetoolsConnector` with the fixed
  `products`/`orders`/`customers` streams windowed on the immutable
  `createdAt` (strict millisecond `where` pre-filter plus exact client-side
  half-open re-check), `limit`/`offset` pagination sorted `(createdAt, id)`
  under `withTotal=false` with midpoint window splitting at the documented
  10000-offset ceiling, client-credentials OAuth
  (`BALT_COMMERCETOOLS_PROJECT_KEY`, `BALT_COMMERCETOOLS_REGION`,
  `BALT_COMMERCETOOLS_CLIENT_ID`, `BALT_COMMERCETOOLS_CLIENT_SECRET`,
  optional `BALT_COMMERCETOOLS_SCOPE`; constructor arguments win), stdlib
  `urllib` transport behind a `transport=` seam (no SDK, no new extra),
  page-level schema-drift detection, whole-window materialization into
  deterministic 10,000-row batches, and actionable failure translation with
  no in-process retry. Five-case test suite in
  `tests/test_commercetools_connector.py` plus the contract-gate fixture in
  `tests/contract_cases/commercetools.py`.