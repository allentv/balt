# Proposal

## Why

Conversation intelligence platforms like Gong hold the record of every
customer call a company records, but teams want that history queryable in
their lakehouse next to CRM and product data. balt has no Gong source; this
change adds one, starting with the date-ranged call list endpoint.

## What Changes

- New connector package `src/balt/connectors/gong/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `GongConnector`,
  implementing the structural Connector protocol.
- Streams: one fixed-schema `calls` stream extracted from
  `GET {base_url}/v2/calls` with `fromDateTime`/`toDateTime` set from the
  window and `records.cursor` pagination; exact `[start, end)` filtering is
  re-enforced client-side on each call's `started` timestamp during batch
  construction so the BALT window contract does not depend on the API's
  boundary handling.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps derived from
  the call's ISO-8601 `started`/`scheduled` values, derived `event_date`,
  `partition_by=("event_date",)`, default `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_GONG_BASE_URL`, `BALT_GONG_ACCESS_KEY`, and
  `BALT_GONG_ACCESS_KEY_SECRET`, loaded through a `pydantic-settings`
  `BaseSettings` class (`GongSettings`); HTTP via the standard library with
  an injectable `transport=` seam.
- Unit tests in `tests/test_gong_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering and the
  documented empty-window `404` behavior.

## Capabilities

### New Capabilities

- `connectors/gong`: window-bounded extraction of Gong call metadata as a
  fixed-schema stream, covering window semantics (including exact half-open
  boundaries), cursor pagination, projection/schema drift, configuration,
  deterministic ordering, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; a feature release
  covers the connector batch at release time.
- **Code**: new files only — `src/balt/connectors/gong/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_gong_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: none added — `pydantic-settings` is already a core
  dependency (env-var settings classes); HTTP remains standard library.
