# Changelog — SendGrid connector

Notable changes to `balt.connectors.sendgrid`, newest first.

## [Unreleased]

### Added

- Initial window-bounded implementation of the `sendgrid` source: the
  `SendGridConnector` with fixed `messages` (Email Activity), `stats`
  (daily global statistics), and `bounces` (suppression) `StreamSpec`s —
  recursive time-slicing on the unpaginated `/v3/messages` endpoint,
  `offset` pagination on `/v3/suppression/bounces`, day-grain window
  mapping on `/v3/stats`, half-open `[start, end)` client-side filtering,
  deterministic ordering, strict declared-schema projection with
  zero-batch drift errors, `SendGridSettings` configuration over
  `BALT_SENDGRID_API_KEY`/`BALT_SENDGRID_BASE_URL` with constructor
  overrides, stdlib `urllib` transport behind a `transport=` seam, and
  actionable `SendGridAPIError`/`ConnectionError` failure translation.
