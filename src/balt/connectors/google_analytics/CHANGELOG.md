# Changelog — GoogleAnalytics connector

Notable changes to `balt.connectors.google_analytics`, newest first.

## [Unreleased]

### Added

- Initial implementation: `GoogleAnalyticsConnector` extracting three
  fixed-schema, window-bounded streams from the GA4 Data API `runReport`
  endpoint — `events` (daily event counts by event name: `event_date`,
  `event_name`, `event_count`), `sessions` (daily session and page-view
  totals: `event_date`, `sessions`, `screen_page_views`), and `active_users`
  (daily active and new users: `event_date`, `active_users`, `new_users`) —
  each declared as a module-level `StreamSpec` with
  `overwrite_partition` keyed on `event_date`. Window bounds derive solely
  from `ExtractWindow` (inclusive query dates plus an exact client-side
  `[start, end)` re-filter), `limit`/`offset` pagination covers the whole
  window exactly once, projection mirrors the declared schema, and rows are
  emitted in stable order. Configuration resolves constructor arguments over
  `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN` / `BALT_GOOGLE_ANALYTICS_PROPERTY_ID`
  via `GoogleAnalyticsSettings`; HTTP is standard-library behind an
  injectable `transport=` seam.
