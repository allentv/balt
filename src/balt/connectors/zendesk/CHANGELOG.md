# Changelog — Zendesk connector

Notable changes to `balt.connectors.zendesk`, newest first.

## [Unreleased]

### Added

- Initial `ZendeskConnector`: window-bounded `tickets` and `users` streams
  over the cursor-based Incremental Exports API
  (`GET /api/v2/incremental/{stream}/cursor.json`) — fixed `StreamSpec`s in
  `schemas.py` (`overwrite_partition` keyed on `event_date`, primary key
  `id`), `start_time` derived from `window.start` with cursor-only
  follow-ups through `end_of_stream`, a window-end early stop, exact
  half-open `[start, end)` re-checking, dedupe by `id` with `(updated_at,
  id)` ordering, spec-driven projection, `ZendeskSettings` over
  `BALT_ZENDESK_*` with constructor overrides and missing-value errors
  naming the variables, HTTP Basic `<email>/token:<api_token>` auth over
  stdlib `urllib` behind a `transport=` seam, the five-case test suite in
  `tests/test_zendesk_connector.py`, and the contract-case module in
  `tests/contract_cases/zendesk.py`.
