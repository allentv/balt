# Changelog — Gong connector

Notable changes to `balt.connectors.gong`, newest first.

## [Unreleased]

### Added

- Initial release: `GongConnector` extracting the window-bounded `calls`
  stream from Gong's date-ranged call list endpoint `GET /v2/calls` (Basic
  auth over `BALT_GONG_BASE_URL`, `BALT_GONG_ACCESS_KEY`,
  `BALT_GONG_ACCESS_KEY_SECRET`, `records.cursor` pagination, exact
  half-open `[start, end)` filtering on `started`, spec-driven projection,
  deterministic `started`/`call_id` ordering, documented empty-window `404`
  handling). Standard connector layout introduced by this change:
  `__init__.py` (public re-exports), `schemas.py` (fixed `StreamSpec`s),
  `connector.py` (implementation), `README.md`, and this `CHANGELOG.md`.
