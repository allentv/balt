# Changelog — Productboard connector

Notable changes to `balt.connectors.productboard`, newest first.

## [Unreleased]

### Added

- Initial revision: `ProductboardConnector` with the `features`, `items`, and
  `notes` streams from the Productboard REST API v2 (`GET /v2/entities` with
  `type[]` scoping and `links.next` cursor pagination, `GET /v2/notes` with
  inclusive `createdFrom`/`createdTo` window bounds and authoritative
  client-side half-open correction), the standard connector layout
  (`__init__.py` re-exports, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), configuration via `BALT_PRODUCTBOARD_API_TOKEN`, and a
  stdlib HTTP transport behind an injectable `transport=` seam.
