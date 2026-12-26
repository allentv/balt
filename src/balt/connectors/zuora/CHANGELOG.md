# Changelog — Zuora connector

Notable changes to `balt.connectors.zuora`, newest first.

## [Unreleased]

### Added

- Initial revision: `ZuoraConnector` extracting the window-bounded
  `invoices` stream from `GET /object-query/invoices` (half-open
  `updateddate` filters, `invoice.fields[]` projection, `sort[]` ordering,
  `nextPage` cursor pagination, OAuth2 client-credentials auth via
  `BALT_ZUORA_*` configuration loaded through a `pydantic-settings`
  `ZuoraSettings` class), introduced with the standard connector layout:
  `__init__.py`, `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
