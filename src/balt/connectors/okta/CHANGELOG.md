# Changelog — Okta connector

Notable changes to `balt.connectors.okta`, newest first.

## [Unreleased]

### Added

- Initial revision: `OktaConnector` with the fixed `users` and `logs`
  streams (schema-as-code `StreamSpec`s in `schemas.py`, `tz="UTC"`
  timestamps, derived `event_date` partition column, primary keys
  `id`/`uuid`), SSWS API-token authentication over
  `BALT_OKTA_ORG_URL`/`BALT_OKTA_API_TOKEN` with constructor-first
  precedence, server-side pre-filters with exact client-side half-open
  window re-checks, verbatim `Link: rel="next"` cursor pagination,
  deterministic `(time, id)` sorting and 10,000-row batches, actionable
  401/403/429/connection/malformed-body error translation without
  in-process retry, and buildkite-style schema-drift guarantees (zero
  batches on a missing declared column; undeclared fields dropped).
