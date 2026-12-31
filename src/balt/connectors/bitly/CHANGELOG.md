# Changelog — Bitly connector

Notable changes to `balt.connectors.bitly`, newest first.

## [Unreleased]

### Added

- Initial implementation: `BitlyConnector` with the `clicks` and `links`
  streams over `GET /v4/groups/{group_guid}/clicks` (`unit=day`,
  window-derived `unit_reference`) and
  `GET /v4/groups/{group_guid}/bitlinks` (`created_after`/`created_before`
  epoch guard bounds, `pagination.search_after` paging). Fixed schemas with
  UTC timestamps and derived `event_date` partitions
  (`overwrite_partition`), exact client-side half-open filtering,
  spec-driven projection with zero-batch aborts, deterministic ordering
  (clicks by day; links by `(created_at, id)`), `BALT_BITLY_*` configuration
  via `BitlySettings`, stdlib HTTP behind a `transport=` seam, five-case
  test suite in `tests/test_bitly_connector.py`, and the contract case in
  `tests/contract_cases/bitly.py`.
