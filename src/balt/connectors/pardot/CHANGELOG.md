# Changelog — Pardot connector

Notable changes to `balt.connectors.pardot`, newest first.

## [Unreleased]

### Added

- Initial revision: `PardotConnector` extracting window-bounded v5 object
  records (`objects={"<stream>": "<collection>"}` bindings over one fixed
  `PARDOT_RECORD_SCHEMA`, exact half-open `[start, end)` re-check on
  `updatedAt`/`createdAt`, `fields`-driven projection, page-token pagination
  with the token-only follow-up rule, the 100,000-record sequence cap raised
  as an actionable error, `(date field, id)` deterministic ordering);
  configuration via `PardotSettings` (`BALT_PARDOT_ACCESS_TOKEN`,
  `BALT_PARDOT_BUSINESS_UNIT_ID` with constructor overrides); stdlib HTTP
  behind the `transport=` seam; five-case test suite and contract-gate case.
