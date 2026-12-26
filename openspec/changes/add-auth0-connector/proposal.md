# Proposal

## Why

Auth0 is the system of record for a tenant's user identities and security
audit logs, but balt has no Auth0 source: teams must export users and log
events manually before balt can load them. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Auth0
Management API so pipelines can load user/identity and tenant-log data
into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/auth0/` with the standard
  connector layout: `__init__.py` re-exporting `Auth0Connector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `Auth0Connector` implements the structural Connector protocol with two
  fixed streams:
  - `users` — `GET /api/v2/users` projected onto declared user columns,
    windowed half-open `[start, end)` on `created_at`;
  - `logs` — `GET /api/v2/logs` projected onto declared tenant-log
    columns, windowed half-open on the log `date`.
  Both streams send a server-side Lucene range pre-filter plus
  `sort=<time-field>:1` offset pagination (`per_page=100`), re-check every
  record against the exact half-open window client-side, split the window
  at its midpoint when Auth0's 1,000-result search cap would be exceeded,
  and emit deterministic 10,000-row batches sorted by `(time, id)`.
- Authentication via the OAuth2 client-credentials grant
  (`POST https://<domain>/oauth/token` with
  `audience=https://<domain>/api/v2/`), configured through
  `BALT_AUTH0_DOMAIN`, `BALT_AUTH0_CLIENT_ID`, and
  `BALT_AUTH0_CLIENT_SECRET` (constructor arguments win); config errors
  name the environment variable and failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[auth0]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_auth0_connector.py` with a mocked transport,
  covering the five required cases plus URL/query construction, boundary
  filtering, pagination termination, the 1,000-cap window split, and the
  token request shape; plus an `Auth0Connector` factory registered in the
  contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/auth0` — window-bounded extraction from the Auth0
  Management API: window semantics on immutable time fields, fixed stream
  schemas and projection, offset pagination with the search-cap window
  split, client-credentials configuration, zero-row streams, deterministic
  reruns, rate-limit and failure translation, and schema-drift rules.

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
  is no `auth0` extra to declare.
- **Files:** new `src/balt/connectors/auth0/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_auth0_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
