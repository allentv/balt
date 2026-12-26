# Proposal

## Why

Apple Ads (formerly Search Ads) is the App Store's advertising platform, and
teams running balt pipelines have no path from it into their lakehouse —
campaign and ad group performance stops in Apple's UI or manual CSV exports
while the rest of their ad data already loads through balt connectors.

## What Changes

- New connector package `src/balt/connectors/apple_ads/` with the standard
  connector layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `AppleAdsConnector`, implementing the
  structural Connector protocol.
- Two streams, `campaigns` and `ad_groups`, extracted from the **Apple Ads
  Platform API (v1)** report endpoints `POST
  https://api.ads.apple.com/v1/reports/apps/campaigns/query` and `POST
  https://api.ads.apple.com/v1/reports/apps/adgroups/query` with `DAILY`
  granularity and a `timeRange` derived solely from `ExtractWindow`;
  exact half-open `[start, end)` row selection is enforced client-side on each
  row's `event_date`.
- Windows are split into API-sized chunks: `DAILY` requests are capped at
  90-day spans, and a single-day chunk omits granularity and reads
  `totalMetrics` (the documented shape for a one-day request); the query date
  range over-fetches at most one boundary day and the client-side half-open
  filter decides which daily rows are emitted.
- Ad group reports require a `campaignId` filter, so extracting `ad_groups`
  first enumerates campaigns with the campaigns report for the same time
  range (`options.includeRows=["EMPTY_METRICS"]`), then issues one ad groups
  query per campaign and merges the results.
- Pagination follows the response `pagination` block (`offset`/`pageSize`,
  documented maximum 5000) until every reported row is collected; a failure
  on any chunk aborts with zero batches. Rows are emitted in ascending
  (`event_date`, entity id) order so reruns are deterministic.
- Fixed, explicit `pa.Schema` per stream in `schemas.py` (`event_date` as
  `date32`, `partition_by=("event_date",)`, default `overwrite_partition`);
  requests carry an explicit `fields` list mirroring the declared schema.
- Configuration via constructor arguments falling back to
  `BALT_APPLE_ADS_ACCESS_TOKEN`, `BALT_APPLE_ADS_AD_ACCOUNT_ID`, and
  `BALT_APPLE_ADS_TIME_ZONE` (default `UTC`), loaded through a
  `pydantic-settings` `BaseSettings` class; HTTP via the standard library
  (the access token is minted outside the connector — no OAuth client
  machinery, no new dependency, no optional extra).
- Unit tests in `tests/test_apple_ads_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_apple_ads_contract_case` factory in
  `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/apple-ads` — window-bounded extraction of Apple Ads daily
  campaign and ad group reports as fixed-schema streams, covering window
  semantics (half-open selection on daily rows, chunked time ranges,
  single-day requests), stream-to-endpoint binding including the campaign
  enumeration pass for ad groups, pagination, projection/schema drift,
  configuration, deterministic ordering, and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract (window bounds come from
  `ExtractWindow`, half-open `[start, end)`, zero-row windows yield a valid
  empty stream).
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package, its tests, and its contract-gate factory entry —
  `pyproject.toml` itself is untouched because no dependency is added.
- **Files:** new `src/balt/connectors/apple_ads/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_apple_ads_connector.py`, and an `AppleAdsConnector` factory in
  `_FACTORIES` of `tests/test_connector_contract_gate.py`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP is the standard library (`urllib`), so unlike driver-backed connectors
  (kafka, valkey) no optional extra is added — ADR 0003 is satisfied by not
  introducing a vendor SDK at all.
