# Changelog — HubSpot connector

Notable changes to `balt.connectors.hubspot`, newest first.

## [Unreleased]

### Added

- Initial revision: `HubSpotConnector` extracting the window-bounded
  `contacts` stream from `POST /crm/objects/2026-09/contacts/search`
  (half-open `lastmodifieddate` epoch-ms filters with exact client-side
  boundaries, declared-property projection, `after` cursor pagination,
  10,000-result cap bisection, `Authorization: Bearer` private app token via
  `BALT_HUBSPOT_PRIVATE_APP_TOKEN` loaded through a `pydantic-settings`
  `HubSpotSettings` class), introduced with the standard connector layout:
  `__init__.py`, `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
