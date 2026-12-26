# Proposal

## Why

Xero is the system of record for a tenant's accounting data (invoices,
contacts, payments), but balt has no Xero source: teams must export
spreadsheets or build one-off scripts before balt can load financial data.
This change adds a connector that extracts window-bounded, fixed-schema
streams from the Xero Accounting API so pipelines can load invoice,
contact, and payment data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/xero/` with the standard
  connector layout: `__init__.py` re-exporting `XeroConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `XeroConnector` implements the structural Connector protocol with three
  fixed streams:
  - `invoices` — `GET /api.xro/2.0/Invoices` projected onto declared
    invoice columns, windowed half-open `[start, end)` on
    `UpdatedDateUTC`;
  - `contacts` — `GET /api.xro/2.0/Contacts` projected onto declared
    contact columns, windowed half-open on `UpdatedDateUTC`;
  - `payments` — `GET /api.xro/2.0/Payments` projected onto declared
    payment columns, windowed half-open on `UpdatedDateUTC`.
  Every stream sends a server-side `where=UpdatedDateUTC>=DateTime(…) and
  UpdatedDateUTC<DateTime(…)` pre-filter widened by one day per side,
  re-checks every record against the exact half-open window client-side
  (authoritative), pages with explicit `page`/`pageSize=100` under the
  API's default deterministic order (`UpdatedDateUTC ASC, <id> ASC`), and
  emits deterministic 10,000-row batches sorted by
  `(UpdatedDateUTC, id)`.
- Authentication follows the OAuth 2.0 **authorization code grant with
  refresh token** flow (the standard flow for server-side web-server
  apps): each `extract()` exchanges the stored refresh token at
  `POST https://identity.xero.com/connect/token` (HTTP Basic client
  credentials, `grant_type=refresh_token`) and persists the rotated
  refresh token back to `BALT_XERO_REFRESH_TOKEN_FILE` atomically;
  data requests carry `Authorization: Bearer …` and the required
  `Xero-Tenant-Id` header. Configured through `BALT_XERO_CLIENT_ID`,
  `BALT_XERO_CLIENT_SECRET`, `BALT_XERO_TENANT_ID`, and
  `BALT_XERO_REFRESH_TOKEN_FILE` (constructor arguments win); config
  errors name the environment variable and failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[xero]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_xero_connector.py` with a mocked transport,
  covering the five required cases plus URL/query construction
  (`where`, `page`, `pageSize`), boundary filtering, envelope/pagination
  termination, refresh-token request shape and rotation persistence, and
  429 translation; plus an `XeroConnector` factory registered in the
  contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/xero` — window-bounded extraction from the Xero Accounting
  API: half-open UTC window semantics on `UpdatedDateUTC`, fixed stream
  schemas and projection, deterministic `page`/`pageSize` pagination,
  refresh-token authentication with rotation persistence, zero-row
  streams, deterministic reruns, rate-limit and failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected.** Version bumps
  happen through the release workflow; this change adds no dependency at
  all (stdlib `urllib` transport, pydantic-settings already core), so
  even `[project.optional-dependencies]` is untouched — there is no
  `xero` extra to declare.
- **Files:** new `src/balt/connectors/xero/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_xero_connector.py`, and the `tests/contract_cases/xero.py`
  entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
