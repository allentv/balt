# Changelog — YouTube Analytics connector

Notable changes to `balt.connectors.youtube_analytics`, newest first.

## [Unreleased]

### Added

- Initial revision: `YouTubeAnalyticsConnector` reading the YouTube Analytics
  API `reports.query` endpoint (`GET
  https://youtubeanalytics.googleapis.com/v2/reports`) through the standard
  library behind a `transport=` seam, with two fixed streams — `daily`
  (`dimensions=day`) and `video_daily` (`dimensions=day,video`) over `views`,
  `likes`, `estimatedMinutesWatched`, `subscribersGained`, and
  `subscribersLost` — window-bounded half-open day filtering with a derived
  `event_date` partition column under `overwrite_partition`,
  `columnHeaders`-driven projection, deterministic ordering, and
  `BALT_YOUTUBE_ANALYTICS_*` settings via `YouTubeAnalyticsSettings`; the
  standard package layout (`__init__.py`, `schemas.py`, `connector.py`,
  `README.md`, and this `CHANGELOG.md`) plus the five-case test suite in
  `tests/test_youtube_analytics_connector.py` and the contract-gate case in
  `tests/contract_cases/youtube_analytics.py`.
