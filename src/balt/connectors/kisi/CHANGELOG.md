# Changelog — Kisi connector

Notable changes to `balt.connectors.kisi`, newest first.

## [Unreleased]

### Added

- Initial revision: `KisiConnector` with the four fixed streams `groups`,
  `users`, `locks`, and `events` from the Kisi REST API (half-open
  `created_at` windowing, offset scanning with the 20,000-offset ceiling
  guard, event sets with the 90-day interval split, status polling, and
  cursor pagination), the standard connector layout (`__init__.py`
  re-exports, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  configuration via `BALT_KISI_API_KEY` (`KISI-LOGIN` header), and a stdlib
  HTTP transport behind an injectable `transport=` seam.
