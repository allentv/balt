# Changelog — Buildkite connector

Notable changes to `balt.connectors.buildkite`, newest first.

## [Unreleased]

### Added

- Initial revision: `BuildkiteConnector` with the `builds` stream from
  `GET /api/v2/organizations/{org_slug}/builds` (half-open `created_at`
  windowing, `Link` pagination, deep-page window splitting), the standard
  connector layout (`__init__.py` re-exports, `schemas.py`, `connector.py`,
  `README.md`, `CHANGELOG.md`), configuration via
  `BALT_BUILDKITE_API_TOKEN`/`BALT_BUILDKITE_ORG_SLUG`, and a stdlib HTTP
  transport behind an injectable `transport=` seam.
