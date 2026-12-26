# Proposal

## Why

ServiceNow is the system of record for a tenant's incidents, change
requests, and user accounts, but balt has no ServiceNow source: teams must
export ITSM/HR data manually before balt can load it. This change adds a
connector that extracts window-bounded, fixed-schema streams from the
ServiceNow Table API so pipelines can load incident, change, and user data
into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/servicenow/` with the
  standard connector layout: `__init__.py` re-exporting
  `ServiceNowConnector`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md` (the fixed-schema SaaS API pattern of the buildkite/ashby
  connectors — module-level `StreamSpec` constants, no caller-declared
  bindings).
- `ServiceNowConnector` implements the structural Connector protocol with
  three fixed streams, each read from `GET /api/now/table/{table}` with
  `sysparm_fields` projection onto the declared columns:
  - `incident` — ITSM incident records, windowed half-open `[start, end)`
    on the immutable `sys_created_on`;
  - `change_request` — change records, same window field;
  - `sys_user` — the platform user dimension, same window field.
  Each stream sends a server-side encoded-query range pre-filter
  (`sys_created_on>=…^sys_created_on<…`) inside
  `sysparm_query=…^ORDERBYsys_created_on^ORDERBYsys_id`, re-checks every
  record against the exact half-open window client-side, paginates with
  `sysparm_offset`/`sysparm_limit` (1,000-row pages, offset restarted at 0
  on every extraction), and emits deterministic 10,000-row batches sorted
  by `(sys_created_on, sys_id)`.
- Authentication via HTTP basic (`Authorization: Basic`), configured
  through `BALT_SERVICENOW_INSTANCE`, `BALT_SERVICENOW_USERNAME`, and
  `BALT_SERVICENOW_PASSWORD` (constructor arguments win); config errors
  name the environment variable and failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings), and only GET
  requests are ever issued. **No third-party SDK, therefore no new
  `balt-etl[servicenow]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_servicenow_connector.py` with a mocked
  transport, covering the five required cases plus encoded-query/parameter
  construction, boundary filtering, offset-pagination termination, and the
  basic-auth header; plus a `ServiceNowConnector` factory registered in
  the contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/servicenow` — window-bounded extraction from the ServiceNow
  Table API: window semantics on the immutable creation timestamp, fixed
  stream schemas and projection, deterministic offset pagination,
  basic-auth configuration, read-only GETs, zero-row streams, identical
  reruns, and schema-drift rules.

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
  is no `servicenow` extra to declare.
- **Files:** new `src/balt/connectors/servicenow/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_servicenow_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
