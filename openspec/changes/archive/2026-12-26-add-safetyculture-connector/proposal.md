# Proposal

## Why

SafetyCulture (now Mitti) inspections are the operational record of field
and workplace checks, and teams want that history queryable in their
lakehouse alongside the rest of their ops data. balt has no SafetyCulture
source; this change adds one, starting with the inspections data feed, which
is the endpoint built for exactly this "modified since" sync pattern.

## What Changes

- New connector package `src/balt/connectors/safetyculture/` with the
  standard connector layout: `__init__.py` for public imports,
  implementation modules (`schemas.py`, `connector.py`), `README.md`
  documenting the connector, and `CHANGELOG.md` tracking revisions;
  `__init__.py` exports `SafetyCultureConnector`, implementing the
  structural Connector protocol.
- Streams: one fixed-schema `inspections` stream extracted from
  `GET https://api.mitti.com/feed/inspections` (the SafetyCulture API's
  long-term host; `api.safetyculture.io` remains a working alias) with
  `modified_after=start`, `modified_before=end`, `archived=both`, and
  `completed=both` set from the window; pages are followed via the
  `metadata.next_page` path exactly as returned, and exact `[start, end)`
  filtering is enforced client-side on each inspection's `modified_at`
  because the API does not document its boundary inclusivity.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps parsed from
  RFC 3339 values, derived `event_date`, `partition_by=("event_date",)`,
  default `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_SAFETYCULTURE_API_TOKEN` (and optional
  `BALT_SAFETYCULTURE_BASE_URL`), loaded through a `pydantic-settings`
  `BaseSettings` class (`SafetyCultureSettings`); HTTP via the standard
  library with an injectable `transport=` seam.
- Unit tests in `tests/test_safetyculture_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering and
  `next_page` pagination.

## Capabilities

### New Capabilities

- `connectors/safetyculture`: window-bounded extraction of SafetyCulture
  (Mitti) inspections as a fixed-schema stream, covering window semantics
  (including exact half-open boundaries), next-page cursor pagination,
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
- **Code**: new files only — `src/balt/connectors/safetyculture/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_safetyculture_connector.py`. `contracts.py`,
  `testing.py`, and writers are untouched; the contract gate discovers the
  connector automatically.
- **Dependencies**: none added — `pydantic-settings` is already a core
  dependency (env-var settings classes); HTTP remains standard library.

## Assumptions

- The vendor rebranded SafetyCulture → Mitti; the connector keeps the
  `safetyculture` capability/prefix (the API token variables are
  `BALT_SAFETYCULTURE_*`), while the default base URL is the documented
  long-term host `https://api.mitti.com` (the `api.safetyculture.io` alias
  still works with no shutoff date).
