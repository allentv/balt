# Proposal

## Why

Typeform form responses are a common operational record (lead captures,
surveys, feedback) that teams want archived and queryable in their
lakehouse. balt has no Typeform source; this change adds a connector that
extracts window-bounded response streams from the Typeform Responses API.

## What Changes

- New connector package `src/balt/connectors/typeform/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `TypeformConnector`,
  implementing the structural Connector protocol.
- Streams: one per configured form (caller passes stream-name → form-id
  pairs), extracted from
  `GET https://api.typeform.com/forms/{form_id}/responses` with
  `since=<floor(start)>` and `until=<ceil(end)>` (ISO-8601 UTC to the
  second, both inclusive), `page_size=1000`, `sort=submitted_at,asc`, and
  `after=<last token>` cursor paging; exact `[start, end)` filtering is
  re-enforced client-side on each parsed `submitted_at` during batch
  construction because `until` is inclusive at the window end.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps derived from
  `submitted_at`/`landed_at`, answers kept as canonical JSON); derived
  `event_date`, `partition_by=("event_date",)` with the default
  `overwrite_partition` write mode.
- Configuration via constructor arguments falling back to
  `BALT_TYPEFORM_TOKEN`, loaded through a `pydantic-settings` `BaseSettings`
  class (`TypeformSettings`); HTTP via the standard library behind the
  `transport=` seam.
- Unit tests in `tests/test_typeform_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus token-cursor pagination and exact
  boundary filtering.

## Capabilities

### New Capabilities

- `connectors/typeform`: window-bounded extraction of Typeform form
  responses as fixed-schema streams, covering window semantics (including
  exact half-open boundaries), token-cursor pagination,
  projection/schema drift, configuration, deterministic ordering, and API
  error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/typeform/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_typeform_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: unchanged — `pyarrow` and `pydantic-settings` only;
  HTTP remains standard library.
