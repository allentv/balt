# Proposal

## Why

Cursor is the AI code editor many engineering teams have standardized on,
but its Team Admin API is not a balt source: teams must export per-member
usage and audit events manually (dashboard exports or one-off scripts)
before balt can load them. This change adds a connector that extracts
window-bounded, fixed-schema streams from the Cursor Admin API so
pipelines can load team usage and audit-log data into Iceberg, Delta, or
flat files.

## What Changes

- New connector package `src/balt/connectors/cursor/` with the standard
  connector layout: `__init__.py` re-exporting `CursorConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby/auth0 connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `CursorConnector` implements the structural Connector protocol with two
  fixed streams:
  - `daily_usage` — `POST /teams/daily-usage-data` projected onto
    declared per-member daily usage columns (lines, accepts, Tab/Chat/
    Agent request counts, model/extension fields), windowed half-open
    `[start, end)` on the row's `date` (epoch milliseconds);
  - `audit_logs` — `GET /teams/audit-logs` projected onto declared
    audit-event columns (`event_id`, `timestamp`, `user_email`,
    `event_type`, `application_type`, `ip_address`, canonical JSON
    `event_data`), windowed half-open on the event `timestamp`.

  Both streams send the window bounds as the API's request range (ISO
 8601 UTC for audit logs, epoch milliseconds for usage), split windows
  longer than the API's 30-day range cap into consecutive half-open
  segments that exactly partition the window, page every segment to
  exhaustion (`page`/`pageSize` always sent), re-check each record
  against its segment's exact half-open bounds client-side, and emit
  deterministic 10,000-row batches sorted by `(time field, id)`.
- Authentication via HTTP Basic with the Team API key as the username
  (`Authorization: Basic base64("<api_key>:")`), configured through
  `BALT_CURSOR_API_KEY` (constructor argument wins); config errors name
  the environment variable and connection/request failures raise chained
  `ConnectionError`s preserving the original.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[cursor]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_cursor_connector.py` with a mocked transport,
  covering the five required cases plus 30-day range chunking,
  request-construction (query string vs JSON body), boundary filtering,
  pagination termination, the Basic auth header, constructor-over-env
  precedence, and batch flush; plus a `CursorConnector` factory
  registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/cursor` — window-bounded extraction from the Cursor Admin
  API: window semantics on immutable time fields, fixed stream schemas
  and projection, 30-day range chunking with deterministic pagination,
  API-key configuration and Basic authentication, zero-row streams,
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
  is no `cursor` extra to declare.
- **Files:** new `src/balt/connectors/cursor/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_cursor_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
