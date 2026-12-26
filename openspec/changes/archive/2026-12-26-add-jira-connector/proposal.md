# Proposal

## Why

Balt can only ingest from PostgreSQL today; teams that run planning and delivery
in Jira have no way to land issue history in their lakehouse. This change adds
the first HTTP/SaaS source connector, starting with a single endpoint so the
pattern can be validated before widening coverage.

## What Changes

- New connector package `src/balt/connectors/jira/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `JiraConnector`,
  implementing the structural Connector protocol (no base class, no registry).
- One stream, `issues`, extracted from Jira Cloud's enhanced JQL search
  endpoint `GET /rest/api/3/search/jql`, windowed on the issue `updated` field
  with JQL `updated >= <start> AND updated < <end>`, paged via `nextPageToken`.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps); responses are
  projected to exactly the declared fields.
- Configuration via constructor arguments falling back to `BALT_JIRA_BASE_URL`,
  `BALT_JIRA_EMAIL`, `BALT_JIRA_API_TOKEN` environment variables, loaded
  through a `pydantic-settings` `BaseSettings` class (`JiraSettings`); HTTP
  via the standard library (`urllib`).
- Unit tests in `tests/test_jira_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift).

## Capabilities

### New Capabilities

- `connectors/jira`: window-bounded extraction of Jira issues as a fixed-schema
  stream, covering window semantics, projection/schema drift, configuration,
  deterministic ordering, pagination, and API error behavior for the JQL search
  endpoint.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The change adds a source connector that consumes
  the existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schemas,
  idempotent `overwrite_partition`); it introduces no new protocol obligations.
- **pyproject.toml version**: not bumped by this change. All five new
  connectors land together as one feature release (0.2.0 → 0.3.0) at release
  time, so per-change bumps would conflict.
- **Code**: new files only — `src/balt/connectors/jira/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_jira_connector.py`. The contract gate test discovers
  connector classes automatically; `contracts.py`, `testing.py`, writers, and
  the optional extras are untouched.
- **Dependencies**: `pydantic-settings>=2.6` added (env-var settings classes;
  core dependency rule amended 2026-12-26); HTTP remains standard library.
