# Changelog — RevenueCat connector

Notable changes to `balt.connectors.revenuecat`, newest first.

## [Unreleased]

### Added

- Initial release: `RevenueCatConnector` extracting the window-bounded
  `subscribers` and `transactions` streams from RevenueCat REST API v2
  (`GET /v2/projects/{project_id}/customers` and the per-customer
  `GET .../customers/{customer_id}/purchases` fan-out; Bearer auth over
  `BALT_REVENUECAT_API_KEY` and `BALT_REVENUECAT_PROJECT_ID`, verbatim
  `next_page` cursor walking with a repeated-cursor guard, exact
  half-open `[start, end)` client-side filtering on
  `first_seen_at`/`purchased_at`, spec-driven projection with the
  `revenue_in_usd` sub-object flattened to `revenue_*` columns,
  deterministic timestamp/id ordering, `overwrite_partition` on derived
  `event_date`, and error translation naming the Customer Information
  480 requests/minute rate limit). Standard connector layout introduced
  by this change: `__init__.py` (public re-exports), `schemas.py` (fixed
  `StreamSpec`s), `connector.py` (implementation), `README.md`, and this
  `CHANGELOG.md`.
