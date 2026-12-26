# Proposal

## Why

Square (Block) is the system of record for a seller's payments, orders,
customers, and catalog, but balt has no Square source: teams must export
that data manually before balt can load it. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Square
Connect API so pipelines can load commerce data into Iceberg, Delta, or
flat files.

## What Changes

- New connector package `src/balt/connectors/square/` with the standard
  connector layout: `__init__.py` re-exporting `SquareConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `SquareConnector` implements the structural Connector protocol with
  four fixed streams, all windowed half-open `[start, end)` on the
  immutable `created_at` field:
  - `payments` — `GET /v2/payments` with the `begin_time`/`end_time`
    server-side pre-filter, `sort_field=CREATED_AT` + `sort_order=ASC`
    cursor pagination (`limit` max 100), run once per discovered
    location because the endpoint defaults to the main location only;
  - `orders` — `POST /v2/orders/search` with a
    `query.filter.date_time_filter.created_at` pre-filter and matching
    `CREATED_AT`/`ASC` sort, cursor pagination (`limit` max 1000),
    `location_ids` in chunks of at most 10;
  - `customers` — `POST /v2/customers/search` with a
    `query.filter.created_at` range pre-filter and cursor pagination
    (`limit` max 100);
  - `catalog` — `POST /v2/catalog/search` with an exclusive
    `begin_time` modified-since pre-filter set to one millisecond
    before the window start (a provable superset of the `created_at`
    window), full client-side filtering.
  Every stream re-checks each record against the exact half-open window
  client-side, sorts rows by `(created_at, id)`, and emits deterministic
  10,000-row batches.
- Authentication via `Authorization: Bearer` with a personal access
  token (or a pre-obtained OAuth access token) configured through
  `BALT_SQUARE_ACCESS_TOKEN`, plus optional `BALT_SQUARE_BASE_URL`,
  `BALT_SQUARE_LOCATION_IDS`, and `BALT_SQUARE_API_VERSION` —
  constructor arguments win, config errors name the environment
  variable, and failures raise chained `ConnectionError`s.
- HTTP uses only the standard library behind an injectable transport
  seam (house rule: core stays pyarrow + pydantic-settings). **No
  third-party SDK, therefore no new `balt-etl[square]` extra** — nothing
  changes in `pyproject.toml`.
- Unit tests in `tests/test_square_connector.py` with a mocked
  transport, covering the five required cases plus query/body
  construction, boundary filtering, the per-location loop and
  location chunking, cursor termination, and config precedence; plus a
  `SquareConnector` factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/square` — window-bounded extraction from the Square
  Connect API: window semantics on immutable `created_at` fields,
  fixed stream schemas and projection, server-side time pre-filters with
  authoritative client-side filtering, deterministic cursor pagination
  across location scopes, access-token configuration, zero-row streams,
  deterministic reruns, rate-limit and failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the
  connector implements the existing `Connector` protocol and
  window/projection rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, pydantic-settings
  already core), so even `[project.optional-dependencies]` is untouched —
  there is no `square` extra to declare.
- **Files:** new `src/balt/connectors/square/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_square_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
