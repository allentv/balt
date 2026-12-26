# Changelog — Google Search Console connector

Notable changes to `balt.connectors.google_search_console`, newest first.

## [Unreleased]

### Added

- Initial revision: `GoogleSearchConsoleConnector` extracting the
  window-bounded `search_analytics` stream from
  `POST /webmasters/v3/sites/{siteUrl}/searchAnalytics/query` (inclusive PT
  `startDate`/`endDate` mapping with exact client-side `[start, end)`
  enforcement on date-bucket starts, fixed five-dimension projection with
  `date` → `event_date`, `rowLimit`/`startRow` pagination, deterministic
  client-side ordering, OAuth2 bearer auth via `BALT_GOOGLE_SEARCH_CONSOLE_*`
  configuration loaded through a `pydantic-settings`
  `GoogleSearchConsoleSettings` class), introduced with the standard
  connector layout: `__init__.py`, `schemas.py`, `connector.py`,
  `README.md`, and `CHANGELOG.md`.
