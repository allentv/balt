# Changelog — Marketo connector

Notable changes to `balt.connectors.marketo`, newest first.

## [Unreleased]

### Added

- Initial release: `MarketoConnector` extracting the window-bounded
  `activities` and `leads` streams from Marketo's Bulk Extract APIs over
  `BALT_MARKETO_BASE_URL` and `BALT_MARKETO_ACCESS_TOKEN` (constructor
  overrides included; token minting stays outside the connector). The full
  asynchronous job lifecycle (create → enqueue → poll → download), 31-day
  sub-window splitting with primary-key dedupe, exact half-open `[start,
  end)` filtering, spec-driven CSV projection with declared-column drift
  checks, literal `null` → NULL parsing, deterministic
  (date field, primary key) ordering, and `date_field` allowlisting
  (`updatedAt`/`createdAt`) for `leads`. Standard connector layout introduced
  by this change: `__init__.py` (public re-exports), `schemas.py` (fixed
  `StreamSpec`s), `connector.py` (implementation), `README.md`, and this
  `CHANGELOG.md`.
