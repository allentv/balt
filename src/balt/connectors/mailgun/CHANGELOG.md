# Changelog — Mailgun connector

Notable changes to `balt.connectors.mailgun`, newest first.

## [Unreleased]

### Added

- Initial `MailgunConnector` with fixed `events` and `messages` streams over
  `GET /v3/{domain}/events` and `GET /v3/{domain}/messages`: window-derived,
  second-padded `begin`/`end` bounds with a client-side half-open
  `[start, end)` re-check, `paging.next` pagination issued verbatim,
  spec-driven projection (nested `message.headers` flattened, `tags` stored
  as compact JSON), deterministic `(timestamp, id)` ordering, and zero-batch
  schema-drift validation. Configuration resolves `api_key`/`domain`/
  `api_base` from constructor arguments or `BALT_MAILGUN_API_KEY`,
  `BALT_MAILGUN_DOMAIN`, `BALT_MAILGUN_API_BASE` (EU base URL supported);
  auth is HTTP Basic `api:<key>` with the key never in URLs. Failures raise
  `MailgunAPIError` (status, endpoint, API message), parse errors raise
  `ValueError`, and transport errors become chained `ConnectionError`. HTTP
  stays standard-library `urllib` behind the `transport=` seam — no
  optional extra.
