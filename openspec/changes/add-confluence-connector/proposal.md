# Proposal

## Why

Balt can ingest from Jira but not from Confluence: teams that run their docs
and wikis in Confluence Cloud have no way to land page history and the space
directory in their lakehouse. This change adds the sibling of the shipped
Jira connector — same Atlassian email/API-token auth scheme, CQL instead of
JQL — validating the Atlassian pattern against a second, differently shaped
API (cursor pagination, site-timezone CQL date semantics).

## What Changes

- New connector package `src/balt/connectors/confluence/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md`, and `CHANGELOG.md`;
  `__init__.py` exports `ConfluenceConnector`, implementing the structural
  Connector protocol (no base class, no registry).
- Three fixed streams:
  - `pages` — CQL content search `GET /wiki/rest/api/search` with
    `type = page`, windowed on the result's `lastmodified` timestamp,
    paged via `_links.next` cursor pagination.
  - `blogposts` — the same endpoint and window with `type = blogpost`.
  - `spaces` — the space directory from the v2
    `GET /wiki/api/v2/spaces`, windowed on the space's `createdAt`.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date` partition column); responses are projected to exactly the
  declared fields.
- Configuration via constructor arguments falling back to
  `BALT_CONFLUENCE_BASE_URL`, `BALT_CONFLUENCE_EMAIL`,
  `BALT_CONFLUENCE_API_TOKEN` environment variables, loaded through a
  `pydantic-settings` `BaseSettings` class (`ConfluenceSettings`); HTTP via
  the standard library (`urllib`).
- Unit tests in `tests/test_confluence_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun,
  error handling, schema drift), plus a `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/confluence`: window-bounded extraction of Confluence Cloud
  pages, blog posts, and spaces as fixed-schema streams, covering window
  semantics, CQL pre-filtering, projection/schema drift, configuration,
  deterministic ordering, cursor pagination, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The change adds a source connector that
  consumes the existing contract (half-open `ExtractWindow`, fixed
  `StreamSpec` schemas, idempotent `overwrite_partition`); it introduces no
  new protocol obligations for the data plane, control contract, or
  writers.
- **pyproject.toml version**: not bumped by this change. The version moves
  once at release time per the release workflow; per-change bumps would
  conflict across concurrent changes.
- **Code**: new files only — `src/balt/connectors/confluence/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_confluence_connector.py`, and one factory
  entry in `tests/test_connector_contract_gate.py`. `contracts.py`,
  `testing.py`, writers, `__init__.py`, and SPEC.md are untouched; the
  contract gate discovers connector classes automatically.
- **Dependencies**: none added. `pydantic-settings>=2.6` is already a core
  dependency (per-connector env settings), HTTP stays standard library, and
  no Confluence SDK is introduced — so no optional extra and no ADR 0003
  lazy-import machinery is needed.
