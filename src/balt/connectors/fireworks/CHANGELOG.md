# Changelog — Fireworks connector

Notable changes to `balt.connectors.fireworks`, newest first.

## [Unreleased]

### Added

- Initial release: `FireworksConnector` extracting window-bounded,
  fixed-schema streams from
  `GET /v1/accounts/{account_id}/billingUsage` with stdlib HTTP behind an
  injectable transport seam; environment configuration loads through a
  `pydantic-settings` `FireworksSettings` class. Three streams introduced: `serverless_usage`
  (`SERVERLESS`), `dedicated_usage` (`DEDICATED_DEPLOYMENT`), and
  `training_usage` (`TRAINING`), each with explicit `groupBy` dimensions,
  proto int64 counters parsed to `int64`, derived `event_date` partitioning,
  and deterministic ordering. Windows beyond the API's 31-day cap are tiled
  into consecutive sub-windows. Standard connector layout:
  `__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`.
