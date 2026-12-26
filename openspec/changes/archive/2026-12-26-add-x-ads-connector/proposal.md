# Proposal

## Why

X (Twitter) ad spend and engagement metrics have no path into the lakehouse;
balt has no X Ads source. This change adds one, starting with the single
synchronous analytics resource that campaign and promoted-tweet performance
comes from.

## What Changes

- New connector package `src/balt/connectors/x_ads/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `XAdsConnector`,
  implementing the structural Connector protocol.
- Two streams, `campaigns` (`entity=CAMPAIGN`) and `promoted_tweets`
  (`entity=PROMOTED_TWEET` — the X Ads entity enum has no bare `TWEET`
  value), extracted from the currently documented synchronous analytics
  endpoint `GET https://ads-api.x.com/12/stats/accounts/{account_id}` with
  `start_time`/`end_time` derived from the window, `granularity=HOUR`, and
  exact `[start, end)` filtering enforced client-side on each bucket's start
  timestamp.
- Entity ids are discovered per extract via
  `GET /12/stats/accounts/{account_id}/active_entities` for the window,
  deterministically sorted, and requested in chunks of at most 20 ids; windows
  longer than the endpoint's 7-day limit are split into consecutive
  sub-windows that tile `[start, end)` without overlap.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`, `partition_by=("event_date",)`, default
  `overwrite_partition`); responses are projected to exactly the declared
  metric fields.
- Configuration via constructor arguments falling back to
  `BALT_X_ADS_ACCESS_TOKEN` and `BALT_X_ADS_ACCOUNT_ID`, loaded through a
  `pydantic-settings` `BaseSettings` class (`XAdsSettings`); HTTP via the
  standard library. The OAuth access token is obtained outside the connector
  and supplied through the constructor or environment.
- Unit tests in `tests/test_x_ads_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift).

## Capabilities

### New Capabilities

- `connectors/x-ads`: window-bounded extraction of X Ads performance metrics
  as fixed-schema streams, covering window semantics (including exact
  half-open boundaries and sub-window splitting), entity discovery,
  projection/schema drift, configuration, deterministic ordering, and API
  error behavior for the synchronous analytics endpoint.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open `ExtractWindow`, fixed `StreamSpec` schemas, idempotent
  `overwrite_partition`); it introduces no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all new connectors at release time.
- **Code**: new files only — `src/balt/connectors/x_ads/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_x_ads_connector.py`. The contract gate test discovers
  connector classes automatically; `contracts.py`, `testing.py`, writers, and
  the optional extras are untouched.
- **Dependencies**: `pydantic-settings>=2.6` used for the env-var settings
  class (core dependency rule amended 2026-12-26); HTTP remains standard
  library.
