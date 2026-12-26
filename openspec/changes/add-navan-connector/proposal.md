# Proposal

## Why

Navan (formerly TripActions) is the system of record for a tenant's corporate
travel and expense activity — card and manual expenses, reimbursements, and
accounting-settings audit events — but balt has no Navan source: teams must
export expense data manually before balt can load it. This change adds a
connector that extracts window-bounded, fixed-schema streams from Navan's
publicly documented REST API so pipelines can load expense and audit data
into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/navan/` with the standard
  connector layout: `__init__.py` re-exporting `NavanConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `NavanConnector` implements the structural Connector protocol with two
  fixed streams, both read-only GETs against
  `https://api.navan.com/v1/expense`:
  - `transactions` — `GET /v1/expense/transactions` with all nine
    transaction families (`type=TRANSACTIONS,MANUAL_TRANSACTIONS,CONNECT,
    REPAYMENTS,FEES,ADJUSTMENTS,DAILY_REBATE,DISPUTE,STATEMENT_PAYMENTS`)
    projected onto declared shared columns, windowed half-open
    `[start, end)` on `transaction_date`;
  - `audit_logs` — `GET /v1/expense/audit-logs` projected onto declared
    columns, windowed half-open on `event_timestamp`.
  `transactions` sends a padded server-side `transaction_date.from`/
    `transaction_date.to` pre-filter and splits the window into ≤90-day
    sub-windows (the API caps date ranges at 93 days); `audit_logs` sends
    the window bounds verbatim as `from`/`to` (documented inclusive
    start / exclusive end) and splits into ≤30-day sub-windows (the API
    caps ranges at 31 days). Both re-check every record against the exact
    half-open window client-side, follow keyset `cursor` pagination to
    exhaustion, and emit deterministic 10,000-row batches sorted by
    `(time field, id)`.
- Authentication via the OAuth 2.0 client-credentials grant
  (`POST https://app.navan.com/ta-auth/oauth/token`, or
  `https://app-fra.navan.com/ta-auth/oauth/token` for EU tenants, no
  `scope` parameter per Navan's guidance), configured through
  `BALT_NAVAN_CLIENT_ID`, `BALT_NAVAN_CLIENT_SECRET`, and
  `BALT_NAVAN_REGION` (`US` default / `EU` adds the required
  `X-ta-region=EU` header); constructor arguments win, config errors name
  the environment variable, failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[navan]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_navan_connector.py` with a mocked transport,
  covering the five required cases plus URL/query construction, padded
  date-range and slice bounds, boundary filtering, cursor termination,
  and the token request shape; plus a `NavanConnector` factory registered
  in the contract gate (`tests/test_connector_contract_gate.py`).
- Scope honesty: Navan's official OpenAPI document
  (`https://app.navan.com/openapi.yml`) exposes only `GET /v1/users`
  (read) and `POST /v1/trips` (write/import), and the official developer
  portal (`developer.navan.com`) documents only the Expense API and an
  MCP server. **No public read endpoint for trips/bookings or a
  timestamped traveler directory could be verified**, so those candidate
  streams are excluded rather than invented: `/v1/users` and
  `/v1/expense/users` carry no timestamp field (cannot satisfy the window
  contract), `POST /v1/trips` is a write, and `/v1/expense/activities`
  requires a single `transaction_id`. `booking_details` remains reachable
  as a transaction field group if added later.

## Capabilities

### New Capabilities

- `connectors/navan` — window-bounded extraction from the Navan Expense
  API: window semantics on immutable time fields, fixed stream schemas
  and projection, date-range window slicing under API range caps, cursor
  pagination with padded server-side pre-filters, client-credentials
  configuration, zero-row streams, deterministic reruns, rate-limit and
  failure translation, and schema-drift rules.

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
  is no `navan` extra to declare.
- **Files:** new `src/balt/connectors/navan/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_navan_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).