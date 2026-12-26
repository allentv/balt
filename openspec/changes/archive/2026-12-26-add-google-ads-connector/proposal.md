# Proposal

## Why

Paid-search spend and performance live in Google Ads, but lakehouse teams have
no way to land it next to their other data; balt has no Google Ads source.
This change adds one, starting with the single reporting resource that
campaign-level cost and click metrics come from.

## What Changes

- New connector package `src/balt/connectors/google_ads/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `GoogleAdsConnector`,
  implementing the structural Connector protocol.
- One stream, `campaigns`, extracted from the Google Ads REST API v26 via
  `POST /v26/customers/{customer_id}/googleAds:searchStream` with a GAQL query
  filtered on `segments.date` between dates derived from the window, and exact
  `[start, end)` filtering enforced client-side on each row's `segments.date`.
- `searchStream` returns all results in a single streamed JSON array, so there
  is no cursor pagination to follow; rows are emitted in a stable deterministic
  order (`segments.date`, then `campaign.id`).
- Fixed, explicit `pa.Schema` (tz="UTC" timestamps, derived `event_date`,
  `partition_by=("event_date",)`, default `overwrite_partition`); responses are
  projected to exactly the declared fields (the GAQL `SELECT` list mirrors the
  declared schema).
- Configuration via constructor arguments falling back to
  `BALT_GOOGLE_ADS_ACCESS_TOKEN`, `BALT_GOOGLE_ADS_CUSTOMER_ID`, and the
  optional `BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID`, loaded through a
  `pydantic-settings` `BaseSettings` class (`GoogleAdsSettings`); HTTP via
  the standard library. The OAuth access token is obtained outside the
  connector and supplied through the constructor or environment. No
  developer token: sunset 2026-09-09, neither required nor sent.
- Unit tests in `tests/test_google_ads_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift).

## Capabilities

### New Capabilities

- `connectors/google-ads`: window-bounded extraction of Google Ads campaign
  statistics as a fixed-schema stream, covering window semantics (including
  exact half-open boundaries), projection/schema drift, configuration,
  deterministic ordering, and API error behavior for the `searchStream`
  endpoint.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open `ExtractWindow`, fixed `StreamSpec` schema, idempotent
  `overwrite_partition`); it introduces no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/google_ads/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_google_ads_connector.py`. The contract gate test discovers
  connector classes automatically; `contracts.py`, `testing.py`, writers, and
  the optional extras are untouched.
- **Dependencies**: `pydantic-settings>=2.6` used for the env-var settings
  class (core dependency rule amended 2026-12-26); HTTP remains standard
  library.
