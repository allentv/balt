# Proposal

## Why

Vercel is the deployment platform of record for many teams, but balt has no
Vercel source: teams must export deployment and project history manually
before balt can load it. This change adds a connector that extracts
window-bounded, fixed-schema streams from the Vercel REST API so pipelines
can load deployment and project data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/vercel/` with the standard
  connector layout: `__init__.py` re-exporting `VercelConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/auth0 connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `VercelConnector` implements the structural Connector protocol with two
  fixed streams:
  - `deployments` — `GET /v7/deployments` projected onto declared
    deployment columns, windowed half-open `[start, end)` on the
    immutable `created` timestamp (JavaScript epoch milliseconds);
  - `projects` — `GET /v10/projects` projected onto declared project
    columns, windowed half-open on `createdAt`.
  Both streams re-check every record against the exact half-open window
  client-side; deployments additionally send the API's `since`/`until`
  server-side pre-filter (the only stream whose server filter operates on
  the window's own field). Pagination walks the API's cursor to
  exhaustion — `pagination.next` fed back as `until` for deployments
  (newest-to-oldest), as `from` for projects — with repeat-cursor guards
  and deduplication by id, and the connector emits deterministic
  10,000-row batches sorted by `(time, id)`.
- Authentication via a Vercel access token in the `Authorization: Bearer`
  header, configured through `BALT_VERCEL_TOKEN` with optional
  `BALT_VERCEL_TEAM_ID` team scoping (constructor arguments win); config
  errors name the environment variable and failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[vercel]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_vercel_connector.py` with a mocked transport,
  covering the five required cases plus URL/query construction, boundary
  filtering, cursor termination and no-progress guards, deduplication,
  configuration precedence, and batching; plus a `VercelConnector`
  factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/vercel` — window-bounded extraction from the Vercel REST
  API: window semantics on immutable time fields, fixed stream schemas
  and projection, cursor pagination with deterministic reruns,
  token/team configuration, zero-row streams, rate-limit and failure
  translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, pydantic-settings already
  core), so even `[project.optional-dependencies]` is untouched — there
  is no `vercel` extra to declare.
- **Files:** new `src/balt/connectors/vercel/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_vercel_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
