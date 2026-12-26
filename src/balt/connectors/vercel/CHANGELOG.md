# Changelog — Vercel connector

Notable changes to `balt.connectors.vercel`, newest first.

## [Unreleased]

### Added

- Initial `VercelConnector`: the fixed `deployments` (`GET /v7/deployments`,
  windowed on `created` with a `since`/`until` server-side pre-filter) and
  `projects` (`GET /v10/projects`, windowed on `createdAt`, client-side only)
  streams with declared `event_date`-partitioned schemas, exact half-open
  client-side windowing on immutable creation times, cursor pagination with
  repeat guards and dedupe (`pagination.next` fed back as `until` for
  deployments, as `from` for projects), deterministic `(created_at, id)`
  ordering into 10,000-row batches, `BALT_VERCEL_TOKEN`/`BALT_VERCEL_TEAM_ID`
  configuration with constructor-first precedence, stdlib `urllib` transport
  behind a `transport=` seam, actionable `VercelAPIError` translation
  (401/403 guidance, 429 rate-limit headers, chained `ConnectionError`, no
  in-process retry), and the five-case test suite plus contract-gate factory.
