# Proposal

## Why

HiBob ("Bob") is the HR system of record for many mid-market companies, and
its time-off request history is exactly the kind of people/ops event stream
teams want archived and queryable in their lakehouse. balt has no HiBob
source; this change adds one, starting with the time-off request changes
endpoint, which is the only public read endpoint whose window is expressed
in change timestamps rather than snapshot state.

## What Changes

- New connector package `src/balt/connectors/hibob/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `HiBobConnector`,
  implementing the structural Connector protocol.
- Streams: one fixed-schema `time_off_changes` stream extracted from
  `GET https://api.hibob.com/v1/timeoff/requests/changes` with `since=start`,
  `to=end`, and `includePending=true` set from the window; the endpoint
  returns one complete result set (no pagination), and exact `[start, end)`
  filtering is enforced client-side on each change's `createdOn` timestamp
  because the API does not document its boundary inclusivity.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps derived from
  `createdOn`, plain `date32` values for the request's start/end dates,
  derived `event_date`, `partition_by=("event_date",)`, default
  `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_HIBOB_SERVICE_USER_ID` and `BALT_HIBOB_SERVICE_TOKEN` (HTTP Basic
  `base64(serviceUserId:serviceToken)`), with optional
  `BALT_HIBOB_BASE_URL`, loaded through a `pydantic-settings` `BaseSettings`
  class (`HiBobSettings`); HTTP via the standard library with an injectable
  `transport=` seam.
- Unit tests in `tests/test_hibob_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering.

## Capabilities

### New Capabilities

- `connectors/hibob`: window-bounded extraction of HiBob time-off request
  changes as a fixed-schema stream, covering window semantics (including
  exact half-open boundaries and the API's 6-month range limit),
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
- **Code**: new files only — `src/balt/connectors/hibob/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_hibob_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: none added — `pydantic-settings` is already a core
  dependency (env-var settings classes); HTTP remains standard library.

## Assumptions

- The People/employees snapshot endpoints were rejected as the stream: HiBob's
  `POST /people/search` has no time filter, no `updatedAfter`, no pagination,
  and no documented per-record update timestamp, so no honest
  `ExtractWindow` mapping exists for it. The time-off changes endpoint is
  filtered by *change* timestamp and is the windowed choice.
- `createdOn` arrives without a UTC offset in the documented examples; the
  connector treats naive `createdOn` values as UTC (recorded in design.md).
