# Changelog — Statsig connector

Notable changes to `balt.connectors.statsig`, newest first.

## [Unreleased]

### Added

- Initial release: `StatsigConnector` extracting the window-bounded `gates`,
  `configs`, and `audit_logs` streams from the Statsig Console API
  (`https://statsigapi.net`; `GET /console/v1/gates` with
  `includeArchived=true`, `GET /console/v1/dynamic_configs`,
  `GET /console/v1/audit_logs` with window-derived `startDate`/`endDate`).
  Console-API-key authentication over `BALT_STATSIG_API_KEY` with
  constructor-first precedence (`STATSIG-API-KEY` + `STATSIG-API-VERSION:
  20240601` headers), stdlib `urllib` transport behind a `transport=` seam,
  page-number pagination (`limit=10`), effective-change-time / reconstructed
  `date`+`time` (UTC) windowing with an exact half-open client-side check,
  canonical-JSON string columns, deterministic `id` / `(event_time, id)`
  ordering, 10,000-row batches, and actionable status-bearing errors with no
  in-process retry. Standard connector layout introduced by this change:
  `__init__.py` (public re-exports), `schemas.py` (fixed `StreamSpec`s),
  `connector.py` (implementation), `README.md`, and this `CHANGELOG.md`.
