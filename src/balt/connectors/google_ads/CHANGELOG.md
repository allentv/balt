# Changelog — Google Ads connector

Notable changes to `balt.connectors.google_ads`, newest first.

## [Unreleased]

### Added

- Initial revision: `GoogleAdsConnector` extracting the window-bounded
  `campaigns` daily statistics stream (impressions, clicks, cost) from
  `POST /v26/customers/{customer_id}/googleAds:searchStream` (inclusive GAQL
  `segments.date` bounds plus exact client-side `[start, end)` filtering,
  `segments.date`/`campaign.id` ordering, spec-driven projection, OAuth
  access-token auth via `BALT_GOOGLE_ADS_*` configuration loaded through a
  `pydantic-settings` `GoogleAdsSettings` class), introduced with the
  standard connector layout: `__init__.py`, `schemas.py`, `connector.py`,
  `README.md`, and `CHANGELOG.md`.
