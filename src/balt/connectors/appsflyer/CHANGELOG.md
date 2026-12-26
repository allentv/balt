# Changelog — AppsFlyer connector

Notable changes to `balt.connectors.appsflyer`, newest first.

## [Unreleased]

### Added

- Initial revision: `AppsflyerConnector` extracting the window-bounded
  `aggregates` and `installs` CSV streams from the AppsFlyer Pull API
  (`GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5`
  with inclusive attribution dates and an exact client-side `[start, end)`
  filter on `Date`; `GET
  https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
  with timestamped half-open `from`/`to`, `timezone=UTC`, and
  `maximum_rows=1000000` plus a client-side `Install Time` re-check; response
  integrity gate, deterministic ordering, `Authorization: Bearer` auth via
  `BALT_APPSFYER_*` configuration loaded through a `pydantic-settings`
  `AppsflyerSettings` class), introduced with the standard connector layout:
  `__init__.py`, `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
