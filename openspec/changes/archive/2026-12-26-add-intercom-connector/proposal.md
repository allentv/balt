# Proposal

## Why

Intercom conversations are the support team's system of record (customer
histories, resolutions, ratings) that teams want archived and queryable in
their lakehouse. balt has no Intercom source; this change adds one, starting
with the single search endpoint that returns conversations updated in a
window.

## What Changes

- New connector package `src/balt/connectors/intercom/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `IntercomConnector`, implementing the structural Connector protocol.
- Streams: one `conversations` stream, extracted from
  `POST https://api.intercom.io/conversations/search` with a search query
  combining `updated_at >= start` and `updated_at < end` (UNIX seconds),
  sorted by `updated_at` ascending, and cursor-paginated with
  `pagination.starting_after` until the response's `pages.next.starting_after`
  is absent; exact `[start, end)` filtering is enforced client-side on each
  conversation's `updated_at` during batch construction.
- Requests pin the `Intercom-Version` header (version `2.19`, the latest in
  Intercom's published OpenAPI bundle) and authenticate with
  `Authorization: Bearer <access token>`.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps derived from
  UNIX seconds, derived `event_date`); batches ordered by
  `(updated_at, id)` ascending so reruns are deterministic.
- Configuration via constructor arguments falling back to
  `BALT_INTERCOM_ACCESS_TOKEN` (and optional regional `BALT_INTERCOM_BASE_URL`,
  defaulting to `https://api.intercom.io`), loaded through a
  `pydantic-settings` `BaseSettings` class (`IntercomSettings`); HTTP via the
  standard library.
- Unit tests in `tests/test_intercom_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering and cursor
  pagination.

## Capabilities

### New Capabilities

- `connectors/intercom`: window-bounded extraction of Intercom conversations
  as fixed-schema streams, covering window semantics (including exact
  half-open boundaries), projection/schema drift, configuration,
  deterministic ordering, cursor pagination, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; feature releases are
  cut at release time, and no dependency changes are needed — `pyarrow` and
  `pydantic-settings` are already the only core dependencies and HTTP stays
  standard library.
- **Code**: new files only — `src/balt/connectors/intercom/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_intercom_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: none added (pydantic-settings is already a core
  dependency; the transport remains `urllib` behind the `transport=` seam).
