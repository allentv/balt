# Proposal

## Why

Ashby is the system of record for a company's hiring funnel — applications,
candidates, and interview schedules — and people/ops teams want that history
queryable in their lakehouse alongside HR and product data. balt has no
Ashby source; this change adds one.

## What Changes

- New connector package `src/balt/connectors/ashby/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `AshbyConnector`,
  implementing the structural Connector protocol.
- Streams: two fixed-schema streams —
  - `applications` from `POST https://api.ashbyhq.com/application.list`,
  - `interview_schedules` from `POST https://api.ashbyhq.com/interviewSchedule.list`
    (each schedule's nested `interviewEvents` array preserved as a
    deterministic JSON string column).
- Windowing: Ashby's list endpoints expose **no server-side filter on update
  time** — their only time params (`createdAfter`/`createdBefore`) filter
  creation time, alongside `limit`, `cursor`, and `syncToken` — so
  `extract()` pages through the full cursor-paginated result set and applies
  the exact half-open `[start, end)` filter client-side on each record's
  `updatedAt` (the design.md documents this honestly, including why the
  stateful `syncToken` incremental mode is rejected for a stateless
  windowed extract).
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps derived from
  Ashby's ISO-8601 values, derived `event_date`, `partition_by=("event_date",)`,
  default `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_ASHBY_API_KEY` (and optional `BALT_ASHBY_BASE_URL`), loaded through a
  `pydantic-settings` `BaseSettings` class (`AshbySettings`); HTTP via the
  standard library with an injectable `transport=` seam.
- Unit tests in `tests/test_ashby_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering and the
  no-time-filter design.

## Capabilities

### New Capabilities

- `connectors/ashby`: window-bounded extraction of Ashby applications and
  interview schedules as fixed-schema streams, covering window semantics
  (including client-side half-open boundaries), cursor pagination,
  projection/schema drift, configuration, deterministic ordering, and API
  error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; a feature release
  covers the connector batch at release time.
- **Code**: new files only — `src/balt/connectors/ashby/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_ashby_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: none added — `pydantic-settings` is already a core
  dependency (env-var settings classes); HTTP remains standard library.
