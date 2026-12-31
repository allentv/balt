# Changelog — Confluence connector

Notable changes to `balt.connectors.confluence`, newest first.

## [Unreleased]

### Added

- Initial implementation: `ConfluenceConnector` with three fixed streams —
  `pages` and `blogposts` from `GET /wiki/rest/api/search` (CQL
  `type = page` / `type = blogpost`, windowed on `lastModified` with a ±24 h
  superset pre-filter and an exact half-open client-side re-check, paged via
  `_links.next` cursor URLs) and `spaces` from `GET /wiki/api/v2/spaces`
  (windowed on `createdAt`, `limit=250`, `_links.next` pagination).
  Configuration resolves from constructor arguments over
  `BALT_CONFLUENCE_BASE_URL` / `BALT_CONFLUENCE_EMAIL` /
  `BALT_CONFLUENCE_API_TOKEN` through the `ConfluenceSettings`
  `pydantic-settings` class; HTTP runs through the stdlib behind an
  injectable `transport=` seam. Deterministic `(time value, id)` ordering and
  `overwrite_partition` batches keyed on `event_date` make reruns
  idempotent. Package layout: `__init__.py`, `schemas.py`, `connector.py`,
  `README.md`, and this `CHANGELOG.md`.
