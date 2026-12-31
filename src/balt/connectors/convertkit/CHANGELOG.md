# Changelog — ConvertKit connector

Notable changes to `balt.connectors.convertkit`, newest first.

## [Unreleased]

### Added

- Initial release: `ConvertKitConnector` with fixed `subscribers`
  (`GET /v4/subscribers`, day-padded `created_after`/`created_before` plus
  client-side half-open `created_at` filter) and `campaigns`
  (`GET /v4/broadcasts`, client-side-only filtering) streams, cursor
  pagination via `pagination.end_cursor`, deterministic `(created_at, id)`
  ordering, spec-driven projection with zero-batch schema-drift errors, and
  `ConvertKitAPIError`/`ConnectionError` failure translation. Configuration:
  `BALT_CONVERTKIT_API_KEY` via `ConvertKitSettings` with a constructor
  `api_key` override; `X-Kit-Api-Key` header auth; stdlib `urllib` transport
  behind a `transport=` seam (no SDK, no optional extra).