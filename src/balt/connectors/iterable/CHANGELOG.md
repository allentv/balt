# Changelog — Iterable connector

Notable changes to `balt.connectors.iterable`, newest first.

## [Unreleased]

### Added

- Initial release: `IterableConnector` extracting window-bounded streams
  from Iterable's REST API — the fixed `campaigns` stream
  (`GET /api/campaigns` with `page`/`pageSize=1000`/`sort=+createdAt`,
  `nextPageUrl` traversal with an early stop once a page reaches
  `window.end`) and caller-bound `catalog_items` streams
  (`GET /api/catalogs/{catalogName}/items` with `page`/`pageSize`
  exhaustion, client-side half-open filtering on `lastModified`). Config
  via `BALT_ITERABLE_API_KEY` (the `Api-Key` header) and
  `BALT_ITERABLE_BASE_URL` (USDC default, EU override) with constructor
  precedence through `IterableSettings`; stdlib `urllib` behind an
  injectable `transport=` seam (no optional extra). Spec-driven
  snake_case projection with epoch-millisecond timestamps parsed to
  tz-aware UTC, compact-JSON `labels`/`value` columns, derived
  `event_date` partition column, deterministic `(created_at, id)` /
  `item_id` ordering, `IterableAPIError`/`ValueError`/chained
  `ConnectionError` failure translation, and the standard package layout
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, this
  `CHANGELOG.md`) with the five-case suite in
  `tests/test_iterable_connector.py` and a contract case in
  `tests/contract_cases/iterable.py`.
