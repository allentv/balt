# Changelog — Deputy connector

Notable changes to `balt.connectors.deputy`, newest first.

## [Unreleased]

### Added

- Initial revision: `DeputyConnector` with the `employees`, `timesheets`, and
  `leave` streams read via `POST /api/v1/resource/<Object>/QUERY` (half-open
  `Created` windowing with a widened server-side pre-filter and an exact
  client-side re-check, deterministic `Id`-ascending offset pagination capped
  at 500 records per response, `(Created, Id)` batch order), the standard
  connector layout (`__init__.py` re-exports, `schemas.py`, `connector.py`,
  `README.md`, `CHANGELOG.md`), configuration via
  `BALT_DEPUTY_BASE_URL`/`BALT_DEPUTY_TOKEN` with constructor-first
  precedence, permanent-token bearer authentication, read-only QUERY requests,
  and a stdlib HTTP transport behind an injectable `transport=` seam (no
  optional extra — core stays `pyarrow` + `pydantic-settings`).
