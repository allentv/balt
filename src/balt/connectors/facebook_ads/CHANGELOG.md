# Changelog — Facebook Ads connector

Notable changes to `balt.connectors.facebook_ads`, newest first.

## [Unreleased]

### Added

- Initial revision: `FacebookAdsConnector` extracting the window-bounded
  `campaigns` and `ads` daily-insight streams from
  `GET /v27.0/act_<ad_account_id>/insights` (inclusive `time_ranges` with an
  exact client-side `[start, end)` filter on `date_start`, per-stream `level`
  and `fields` projection, `paging.next` pagination, deterministic
  (`date_start`, entity id) ordering, `Authorization: Bearer` auth via
  `BALT_FACEBOOK_*` configuration loaded through a `pydantic-settings`
  `FacebookAdsSettings` class), introduced with the standard connector
  layout: `__init__.py`, `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
