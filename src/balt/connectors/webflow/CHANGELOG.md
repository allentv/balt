# Changelog — Webflow connector

Notable changes to `balt.connectors.webflow`, newest first.

## [Unreleased]

### Added

- Initial revision: `WebflowConnector` extracting the three read-only,
  window-bounded streams introduced by this change — `sites`
  (`GET /v2/sites`), `collections`
  (`GET /v2/sites/{site_id}/collections`), and `items`
  (`GET /v2/collections/{collection_id}/items`, paged with `offset`/`limit`
  and tagged with `collection_id`) — from the Webflow Data API v2, with an
  exact client-side `[start, end)` filter on `last_updated`, one fixed schema
  per stream (compact-JSON `field_data` fits every collection), stable
  ordering, `Authorization: Bearer` auth via `BALT_WEBFLOW_ACCESS_TOKEN` /
  `BALT_WEBFLOW_SITE_ID` loaded through a `pydantic-settings`
  `WebflowSettings` class, and stdlib HTTP behind the `transport=` seam.
  Introduced with the standard connector layout: `__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, and `CHANGELOG.md`.
