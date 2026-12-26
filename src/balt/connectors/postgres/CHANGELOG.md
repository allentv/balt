# Changelog — Postgres connector

Notable changes to `balt.connectors.postgres`, newest first.

## [Unreleased]

### Changed

- Folder restructured to the standard connector layout: implementation moved
  to `connector.py`, `__init__.py` reduced to public re-exports, and
  `README.md`/`CHANGELOG.md` added. No behavior change.

## [0.2.0] — 2026-12-26

### Added

- Initial release: `PostgresConnector` extracting window-bounded,
  fixed-schema streams over psycopg 3 behind the `balt-etl[postgres]` extra,
  with spec-driven projection, half-open window filtering, and deterministic
  batch ordering.
