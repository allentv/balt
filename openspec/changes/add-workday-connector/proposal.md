# Proposal

## Why

Workday HCM is the system of record for a tenant's workforce data, but
balt has no Workday source: teams must export worker reports manually
before balt can load them. This change adds a connector that extracts
window-bounded, fixed-schema streams from a Workday HCM custom report
published through Reports-as-a-Service (RaaS), so pipelines can load
worker data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/workday/` with the
  standard connector layout: `__init__.py` re-exporting
  `WorkdayConnector`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md` (the fixed-schema SaaS API pattern of the
  buildkite/ashby connectors — module-level `StreamSpec` constants, no
  caller-declared bindings).
- `WorkdayConnector` implements the structural Connector protocol with
  one fixed stream:
  - `workers` — a single `GET` of the tenant's report web-service URL
    with `format=json`, rows read from the response's `Report_Entry`
    array and projected onto declared columns, windowed half-open
    `[start, end)` on the report's `Hire_Date` column.
  The whole report arrives in one response (Workday documents report
  output as a single downloadable file with no paging parameters), so
  there is no pagination; the connector re-checks every row against the
  exact half-open window client-side and emits deterministic
  10,000-row batches sorted by `(Hire_Date, Employee_ID)`.
- Authentication via HTTP Basic on every request with Integration
  System User (ISU) credentials, configured through
  `BALT_WORKDAY_REPORT_URL`, `BALT_WORKDAY_USERNAME`, and
  `BALT_WORKDAY_PASSWORD` (constructor arguments win); config errors
  name the environment variable and failures raise chained errors.
- The report itself is the tenant-side schema contract: the README
  documents the required `workers` report columns (XML aliases) and the
  "Enable as Web Service" / "View URLs" publication steps. The
  connector never introspects the report (no XSD or metadata calls).
- HTTP uses only the standard library behind an injectable transport
  seam (house rule: core stays pyarrow + pydantic-settings). **No
  third-party SDK, therefore no new `balt-etl[workday]` extra** —
  nothing changes in `pyproject.toml`.
- Unit tests in `tests/test_workday_connector.py` with a mocked
  transport, covering the five required cases plus URL construction
  (`format=json`), the Basic auth header, boundary filtering, `Report_Entry`
  parsing, and batch flushing; plus a `WorkdayConnector` factory
  registered in the contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/workday` — window-bounded extraction from a Workday HCM
  RaaS custom report: window semantics on the report's time column,
  fixed stream schema and projection, whole-response JSON parsing with
  deterministic ordering, ISU basic-auth configuration, zero-row
  streams, deterministic reruns, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected.** Version bumps
  happen through the release workflow; this change adds no dependency
  at all (stdlib `urllib` transport, pydantic-settings already core), so
  even `[project.optional-dependencies]` is untouched — there is no
  `workday` extra to declare.
- **Files:** new `src/balt/connectors/workday/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_workday_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used — Workday's report surface is a plain
  HTTPS GET).
