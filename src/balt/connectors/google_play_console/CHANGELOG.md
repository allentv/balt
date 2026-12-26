# Changelog — Google Play Console connector

Notable changes to `balt.connectors.google_play_console`, newest first.

## [Unreleased]

### Added

- Initial release: `GooglePlayConsoleConnector` extracting hourly,
  window-bounded vitals streams (`crash_rate`, `anr_rate`) from
  `POST https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/{metricSet}:query`
  with HOURLY UTC buckets, exact half-open `[start, end)` client-side
  filtering, `nextPageToken` pagination, ascending deterministic ordering in
  batches of 10,000, `BALT_GOOGLE_PLAY_PACKAGE_NAME` /
  `BALT_GOOGLE_PLAY_ACCESS_TOKEN` configuration, and stdlib HTTP behind an
  injectable `transport=` seam. Streams bind via
  `metric_sets={"<stream>": "<metric-set-id>"}` (defaults: `crash_rate` ->
  `crashRateMetricSet`, `anr_rate` -> `anrRateMetricSet`). Standard connector
  layout introduced: `__init__.py` (public re-exports), `schemas.py`,
  `connector.py`, `README.md`, and `CHANGELOG.md`.
- Environment configuration composed with `GooglePlayConsoleSettings`, a
  `pydantic-settings` `BaseSettings` class: `package_name`/`access_token` map
  to `BALT_GOOGLE_PLAY_PACKAGE_NAME`/`BALT_GOOGLE_PLAY_ACCESS_TOKEN`, every
  field description names its variable, and an explicit constructor value
  still wins over the environment.
