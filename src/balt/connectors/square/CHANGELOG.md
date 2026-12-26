# Changelog — Square connector

Notable changes to `balt.connectors.square`, newest first.

## [Unreleased]

### Added

- Initial revision: `SquareConnector` extracting the window-bounded
  `payments` (`GET /v2/payments`, one walk per discovered or configured
  location), `orders` (`POST /v2/orders/search`, `location_ids` chunked to
  10), `customers` (`POST /v2/customers/search`), and `catalog`
  (`POST /v2/catalog/search`, exclusive `begin_time` one millisecond before
  the window start) streams — half-open `[start, end)` client-side re-checks
  on `created_at`, forward-only cursor pagination, deterministic
  `(created_at, id)` ordering, and 10,000-row batches. Standard connector
  layout introduced by this change: `__init__.py` (public re-exports),
  `schemas.py` (fixed `StreamSpec`s), `connector.py` (implementation),
  `README.md`, and this `CHANGELOG.md`. Configuration via
  `BALT_SQUARE_ACCESS_TOKEN`, `BALT_SQUARE_BASE_URL`,
  `BALT_SQUARE_LOCATION_IDS`, and `BALT_SQUARE_API_VERSION` with
  constructor-first precedence; stdlib HTTP transport behind an injectable
  `transport=` seam (no SDK, no new extra — `pyproject.toml` unchanged).
