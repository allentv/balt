# Proposal

## Why

Finance and revenue analytics need Zuora Billing data (invoices first) loaded
into the lakehouse on a schedule, and balt has no Zuora source. This change
adds the Zuora connector, starting with one object through a single query
endpoint.

## What Changes

- New connector package `src/balt/connectors/zuora/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `ZuoraConnector`,
  implementing the structural Connector protocol.
- One stream, `invoices`, extracted from the Object Query endpoint
  `GET /object-query/invoices` with
  `filter[]=updateddate.GE:<start>&filter[]=updateddate.LT:<end>` (a direct
  half-open match for `ExtractWindow`), `sort[]=updateddate.ASC`, explicit
  `invoice.fields[]` projection, and cursor pagination (`nextPage` → `cursor`,
  `pageSize` ≤ 99).
- OAuth2 client-credentials token fetch (`POST /oauth/token`) cached per
  extraction; configuration via constructor arguments falling back to
  `BALT_ZUORA_CLIENT_ID`, `BALT_ZUORA_CLIENT_SECRET`, and `BALT_ZUORA_HOST`.
- Fixed, explicit `pa.Schema` (tz="UTC" timestamps); responses are projected
  to exactly the declared fields. HTTP via the standard library; environment
  configuration loads through a `pydantic-settings` `BaseSettings` class
  (`ZuoraSettings`; core dependency rule amended 2026-12-26).
- Unit tests in `tests/test_zuora_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift).

## Capabilities

### New Capabilities

- `connectors/zuora-billing`: window-bounded extraction of Zuora Billing
  objects (invoices first) as fixed-schema streams, covering window semantics,
  projection/schema drift, configuration, deterministic ordering, cursor
  pagination, OAuth authentication, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all five connectors at release time.
- **Code**: new files only — `src/balt/connectors/zuora/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_zuora_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: `pydantic-settings>=2.6` added (env-var settings classes;
  core dependency rule amended 2026-12-26); HTTP remains standard library.
