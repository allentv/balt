# Changelog — Apple Ads connector

Notable changes to `balt.connectors.apple_ads`, newest first.

## [Unreleased]

### Added

- Initial implementation: `AppleAdsConnector` (`name = "apple-ads"`) with the
  fixed-schema `campaigns` and `ad_groups` streams (`event_date` `date32`
  partition key, `overwrite_partition`), Apple Ads Platform API (v1) report
  extraction (`POST /v1/reports/apps/{campaigns,adgroups}/query`) with
  window-derived `timeRange` chunked at the 90-day `DAILY` cap, the
  single-day no-granularity `totalMetrics` shape, the two-pass ad group flow
  (`options.includeRows=["EMPTY_METRICS"]` enumeration + per-campaign
  `campaignId` filter), pagination to the reported total, exact client-side
  `[start, end)` filtering, deterministic (`event_date`, entity id) ordering,
  10,000-row batching, spec-driven projection, and actionable error
  translation. Configuration resolves constructor arguments over
  `BALT_APPLE_ADS_ACCESS_TOKEN`, `BALT_APPLE_ADS_AD_ACCOUNT_ID`, and
  `BALT_APPLE_ADS_TIME_ZONE` (default `UTC`, accepted `UTC`/`ORTZ`) through
  `AppleAdsSettings`; HTTP is the standard library behind a `transport=`
  seam. Contract coverage lives in `tests/test_apple_ads_connector.py` and
  `tests/contract_cases/apple_ads.py`.
