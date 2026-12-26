# Proposal

## Why

HubSpot CRM records (contacts and, later, deals/companies/tickets) are a
common lakehouse source for marketing and revenue analytics, and balt has no
HubSpot source. This change adds a connector that extracts window-bounded
streams of contact records from the HubSpot CRM Search API so pipelines can
load HubSpot data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/hubspot/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `HubSpotConnector`,
  implementing the structural Connector protocol.
- One stream (`contacts`) extracted from
  `POST https://api.hubspot.com/crm/objects/2026-09/contacts/search` with a
  `lastmodifieddate` filter group bounding the window (`GTE` start, `LT` end
  in epoch milliseconds), a single ascending `lastmodifieddate` sort, a
  200-row page limit, and `after` cursor paging from `paging.next.after`;
  exact `[start, end)` filtering is re-enforced client-side on each parsed
  timestamp during batch construction.
- Honest handling of the Search API's 10,000-result-per-query cap: when a
  window's query would exceed it, the window is bisected on the filter
  timestamp and each sub-window is queried independently, so no records are
  silently truncated; records are deduplicated by id across pages/sub-windows
  because offset cursors over a non-unique sort key can repeat rows at page
  boundaries.
- Fixed, explicit `pa.Schema` (tz="UTC" timestamps, derived `event_date` from
  `lastmodifieddate`); `partition_by=("event_date",)` with the default
  `overwrite_partition` write mode.
- Configuration via constructor `token` falling back to
  `BALT_HUBSPOT_PRIVATE_APP_TOKEN`, loaded through a `pydantic-settings`
  `BaseSettings` class (`HubSpotSettings`); HTTP via the standard library
  behind the `transport=` seam.
- Unit tests in `tests/test_hubspot_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus cursor pagination, boundary
  filtering, and window bisection at the result cap.

## Capabilities

### New Capabilities

- `connectors/hubspot`: window-bounded extraction of HubSpot CRM contact
  records as a fixed-schema stream, covering window semantics (including
  exact half-open boundaries), cursor pagination, search-cap window
  splitting, projection/schema drift, configuration, deterministic ordering,
  and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/hubspot/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_hubspot_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: unchanged — `pyarrow` and `pydantic-settings` only;
  HTTP remains standard library.
