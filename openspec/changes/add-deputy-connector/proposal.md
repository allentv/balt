# Proposal

## Why

Deputy is a workforce/rostering system of record for employees, timesheets,
and leave, but balt has no Deputy source: teams must export that data
manually before balt can load it. This change adds a connector that
extracts window-bounded, fixed-schema streams from a Deputy install's
Resource API so pipelines can load workforce data into Iceberg, Delta, or
flat files.

## What Changes

- New connector package `src/balt/connectors/deputy/` with the standard
  layout: `__init__.py` re-exporting `DeputyConnector`, `connector.py`,
  `schemas.py`, `README.md`, `CHANGELOG.md` (the fixed-schema SaaS API
  pattern of the buildkite/ashby connectors — module-level `StreamSpec`
  constants, no caller-declared bindings).
- `DeputyConnector` implements the structural Connector protocol with
  three fixed streams, all read via
  `POST /api/v1/resource/<Object>/QUERY` (Deputy documents this method
  as always POST even for reads):
  - `employees` — `Employee` records, windowed half-open
    `[start, end)` on `Created`;
  - `timesheets` — `Timesheet` records, windowed half-open on `Created`;
  - `leave` — `Leave` (leave request) records, windowed half-open on
    `Created`.
  Each stream sends a server-side `search` pre-filter on `Created` plus
  an exact client-side half-open re-check (the client-side check is
  authoritative), pages deterministically with `sort: {"Id": "asc"}` and
  `start`/`max` offsets (hard cap 500 records per response), and emits
  deterministic 10,000-row batches sorted by `(Created, Id)`.
- Authentication uses the install's **permanent API token** (a static
  bearer token created at `https://<install>/exec/devapp/oauth_clients`).
  Verified against the official docs: Deputy offers no OAuth
  `client_credentials` grant — the documented flows are
  `authorization_code` plus `refresh_token`, which require an interactive
  redirect and rotate the refresh token on every use, so the permanent
  token is the only stateless server-to-server credential. Configured
  through `BALT_DEPUTY_BASE_URL` and `BALT_DEPUTY_TOKEN` (constructor
  arguments win); config errors name the environment variable and
  failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[deputy]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_deputy_connector.py` with a mocked transport,
  covering the five required cases plus QUERY payload construction
  (search/sort/start/max), boundary filtering, pagination termination,
  batching, and the bearer header; plus a `DeputyConnector` factory
  registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/deputy` — window-bounded extraction from a Deputy install's
  Resource API: window semantics on the immutable `Created` field, fixed
  stream schemas and projection, deterministic QUERY pagination,
  permanent-token configuration, read-only queries, zero-row streams,
  deterministic reruns, rate-limit and failure translation, and
  schema-drift rules.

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
  is no `deputy` extra to declare.
- **Files:** new `src/balt/connectors/deputy/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_deputy_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
