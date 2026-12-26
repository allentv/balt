# Changelog — Intercom connector

Notable changes to `balt.connectors.intercom`, newest first.

## [Unreleased]

### Added

- Initial release: `IntercomConnector` extracting the window-bounded
  `conversations` stream from Intercom's conversation search endpoint
  `POST /conversations/search` (Bearer auth over `BALT_INTERCOM_ACCESS_TOKEN`,
  regional base URL via `BALT_INTERCOM_BASE_URL`, pinned `Intercom-Version:
  2.19`, `starting_after` cursor pagination, exact half-open `updated_at`
  window filtering, spec-driven projection). Standard connector layout
  introduced by this change: `__init__.py` (public re-exports),
  `schemas.py` (fixed `StreamSpec`s), `connector.py` (implementation),
  `README.md`, and this `CHANGELOG.md`.
