# Changelog — X Ads connector

Notable changes to `balt.connectors.x_ads`, newest first.

## [Unreleased]

### Added

- Initial release: `XAdsConnector` extracting window-bounded hourly streams from
  `GET https://ads-api.x.com/12/stats/accounts/{account_id}` with
  `granularity=HOUR`, whole-hour `start_time`/`end_time` (exclusive end), exact
  client-side `[start, end)` bucket filtering, 7-day sub-window tiling, and
  per-extract `active_entities` discovery chunked at 20 ids per request; stdlib
  HTTP behind an injectable transport seam, environment configuration through a
  `pydantic-settings` `XAdsSettings` class. Two streams introduced: `campaigns`
  (`entity=CAMPAIGN`) and `promoted_tweets` (`entity=PROMOTED_TWEET`), each with
  a fixed schema (`entity_id`, hourly UTC `bucket_start`, derived `event_date`
  partitioning, declared nullable `int64` metrics), deterministic ordering, and
  actionable API errors. Standard connector layout: `__init__.py`, `schemas.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`.
