# Proposal

## Why

GitHub issues are a common operational record (bug trackers, feature
requests, incident follow-ups) that teams want archived and queryable in
their lakehouse. balt has no GitHub source; this change adds one, starting
with the single endpoint that returns a repository's issues.

## What Changes

- New connector package `src/balt/connectors/github/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `GitHubConnector`,
  implementing the structural Connector protocol.
- Streams: one `issues` stream for the configured repository
  (`repository="owner/repo"`), extracted from
  `GET https://api.github.com/repos/{owner}/{repo}/issues` with
  `state=all`, `sort=updated`, `direction=asc`, and `since` set to the
  window start in ISO 8601; exact `[start, end)` filtering is enforced
  client-side on each issue's `updated_at` during batch construction, and
  items carrying the `pull_request` key are dropped (GitHub's issues
  endpoints return pull requests too).
- Responses are paginated with the `Link` header (`rel="next"`); because
  results are requested in ascending `updated_at` order, pagination stops
  once an issue reaches the window end. Batches are emitted ordered by
  `(updated_at, id)` ascending so reruns are deterministic.
- Requests pin `X-GitHub-Api-Version: 2022-11-28`, send
  `Accept: application/vnd.github+json`, and authenticate with
  `Authorization: Bearer <PAT>`.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`).
- Configuration via constructor arguments falling back to
  `BALT_GITHUB_TOKEN` / `BALT_GITHUB_REPOSITORY`, loaded through a
  `pydantic-settings` `BaseSettings` class (`GitHubSettings`); HTTP via the
  standard library.
- Unit tests in `tests/test_github_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering, pull
  request exclusion, and Link-header pagination.

## Capabilities

### New Capabilities

- `connectors/github`: window-bounded extraction of GitHub repository issues
  as fixed-schema streams, covering window semantics (including exact
  half-open boundaries), projection/schema drift, configuration,
  deterministic ordering, Link-header pagination, pull request exclusion,
  and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; feature releases are
  cut at release time, and no dependency changes are needed — `pyarrow` and
  `pydantic-settings` are already the only core dependencies and HTTP stays
  standard library.
- **Code**: new files only — `src/balt/connectors/github/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_github_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: none added (pydantic-settings is already a core
  dependency; the transport remains `urllib` behind the `transport=` seam).
