# Proposal

## Why

Meta ad spend and performance live in Facebook Ads, and lakehouse teams want
it queryable alongside their other data; balt has no Facebook Ads source.
This change adds one, starting with the single insights resource that daily
campaign and ad metrics come from.

## What Changes

- New connector package `src/balt/connectors/facebook_ads/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `FacebookAdsConnector`, implementing the structural Connector protocol.
- Two streams, `campaigns` and `ads`, extracted from the Graph API marketing
  insights endpoint `GET /v27.0/act_<ad_account_id>/insights` with
  `level=campaign`/`level=ad`, `time_increment=1`, and `time_ranges` derived
  from the window; exact `[start, end)` filtering is enforced client-side on
  each row's `date_start`.
- Insights are daily-granularity rows; the window maps to inclusive
  `since`/`until` dates that over-fetch at most one boundary day, and the
  client-side half-open filter decides which daily rows are emitted
  (sub-day windows are handled honestly — see design.md).
- Pagination follows `paging.next` until it is absent; batches are emitted in
  ascending (`date_start`, entity id) order so reruns are deterministic.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`, `partition_by=("event_date",)`, default
  `overwrite_partition`); responses are projected to exactly the declared
  fields via the `fields` parameter.
- Configuration via constructor arguments falling back to
  `BALT_FACEBOOK_ACCESS_TOKEN` and `BALT_FACEBOOK_AD_ACCOUNT_ID`, loaded
  through a `pydantic-settings` `BaseSettings` class (`FacebookAdsSettings`);
  HTTP via the standard library. The OAuth access token (system-user or
  long-lived user token) is obtained outside the connector and supplied
  through the constructor or environment.
- Unit tests in `tests/test_facebook_ads_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift).

## Capabilities

### New Capabilities

- `connectors/facebook-ads`: window-bounded extraction of Facebook Ads daily
  insights as fixed-schema streams, covering window semantics (including exact
  half-open boundaries and daily granularity), projection/schema drift,
  configuration, deterministic ordering, cursor pagination, and API error
  behavior for the insights endpoint.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open `ExtractWindow`, fixed `StreamSpec` schemas, idempotent
  `overwrite_partition`); it introduces no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/facebook_ads/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_facebook_ads_connector.py`. The contract gate test discovers
  connector classes automatically; `contracts.py`, `testing.py`, writers, and
  the optional extras are untouched.
- **Dependencies**: `pydantic-settings>=2.6` used for the env-var settings
  class (core dependency rule amended 2026-12-26); HTTP remains standard
  library.
