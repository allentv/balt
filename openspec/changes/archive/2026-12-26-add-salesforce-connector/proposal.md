# Proposal

## Why

Salesforce CRM data (accounts, contacts, opportunities, and custom objects)
is a common lakehouse source for revenue and operations analytics, and balt
has no Salesforce source. This change adds a connector that extracts
window-bounded record streams from the Salesforce REST query API so pipelines
can load CRM records into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/salesforce/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `SalesforceConnector`,
  implementing the structural Connector protocol.
- Streams: one per configured sObject (caller passes stream-name → object API
  name pairs), extracted from `GET {instance_url}/services/data/v68.0/query`
  (API v68.0, the current release as of 2026-12-26) with a SOQL `WHERE` clause
  binding the configured date field (`LastModifiedDate` by default, or
  `CreatedDate`) to the window bounds using ISO-8601 datetime literals and
  `ORDER BY <date_field> ASC, Id ASC`; exact `[start, end)` filtering is
  re-enforced client-side on each parsed timestamp during batch construction.
- Pagination via Salesforce query locators: follow `nextRecordsUrl` until the
  response reports `done: true` so records beyond the first 2,000-record
  batch are still emitted.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date` from the configured date field); `partition_by=("event_date",)`
  with the default `overwrite_partition` write mode.
- Configuration via constructor arguments falling back to
  `BALT_SALESFORCE_INSTANCE_URL` and `BALT_SALESFORCE_ACCESS_TOKEN`, loaded
  through a `pydantic-settings` `BaseSettings` class (`SalesforceSettings`);
  OAuth token acquisition happens outside the connector (documented in the
  README); HTTP via the standard library behind the `transport=` seam.
- Unit tests in `tests/test_salesforce_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus query-locator pagination and exact
  boundary filtering.

## Capabilities

### New Capabilities

- `connectors/salesforce`: window-bounded extraction of Salesforce sObject
  records as fixed-schema streams, covering window semantics (including exact
  half-open boundaries), query-locator pagination, projection/schema drift,
  configuration, deterministic ordering, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/salesforce/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_salesforce_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: unchanged — `pyarrow` and `pydantic-settings` only;
  HTTP remains standard library.
