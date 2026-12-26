# Proposal

## Why

CI/CD build history is a standard lakehouse dataset (deployment frequency, lead
time, flake analysis), and balt cannot ingest it: there is no Buildkite source.
This change adds the Buildkite connector, starting with the single endpoint
that lists an organization's builds.

## What Changes

- New connector package `src/balt/connectors/buildkite/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `BuildkiteConnector`, implementing the structural Connector protocol.
- One stream, `builds`, extracted from
  `GET /api/v2/organizations/{org_slug}/builds` with
  `created_from=<start>&created_to=<end>` (ISO-8601 window filter) and
  `created_at`-ascending ordering, paged with `per_page`/`page`.
- The API rejects pages deeper than `page × per_page > 1000`; when a window
  exceeds that budget, `extract()` splits the window in half and recurses so
  every build in the window is still emitted exactly once and in order.
- Fixed, explicit `pa.Schema` (tz="UTC" timestamps); responses are projected
  to exactly the declared fields (nested `pipeline`/`creator` flattened).
- Configuration via constructor arguments falling back to
  `BALT_BUILDKITE_API_TOKEN` and `BALT_BUILDKITE_ORG_SLUG`, loaded through a
  `pydantic-settings` `BaseSettings` class (`BuildkiteSettings`); HTTP via
  the standard library.
- Unit tests in `tests/test_buildkite_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus the deep-page window split.

## Capabilities

### New Capabilities

- `connectors/buildkite`: window-bounded extraction of Buildkite organization
  builds as a fixed-schema stream, covering window semantics,
  projection/schema drift, configuration, deterministic ordering, pagination
  (including the deep-page limit), and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); window
  splitting for the deep-page limit is an internal transport detail that
  preserves the same observable semantics.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all five connectors at release time.
- **Code**: new files only — `src/balt/connectors/buildkite/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_buildkite_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: `pydantic-settings>=2.6` added (env-var settings classes;
  core dependency rule amended 2026-12-26); HTTP remains standard library.
