# Changelog — HiBob connector

Notable changes to `balt.connectors.hibob`, newest first.

## [Unreleased]

### Added

- Initial revision: `HiBobConnector` extracting the window-bounded
  `time_off_changes` stream from `GET /timeoff/requests/changes` (half-open
  client-side `createdOn` filtering, 6-month `since`/`to` range validation,
  `includePending=true`, ascending change ordering, service-user Basic auth
  via `BALT_HIBOB_*` configuration loaded through a `pydantic-settings`
  `HiBobSettings` class), introduced with the standard connector layout:
  `__init__.py`, `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
