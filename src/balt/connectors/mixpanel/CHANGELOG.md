# Changelog — Mixpanel connector

Notable changes to `balt.connectors.mixpanel`, newest first.

## [Unreleased]

### Added

- Initial revision: `MixpanelConnector` with the fixed-schema `events`
  stream extracted from Mixpanel's Raw Event Export API
  (`GET /api/2.0/export`, inclusive `from_date`/`to_date` day range,
  `time_in_ms=true`, JSONL) — exact client-side half-open `[start, end)`
  trim on event time, spec-driven projection (`event`, `time`,
  `distinct_id`, `insert_id`, nullable `session_id`, canonical compact
  JSON `properties`, derived `event_date` partition column), deterministic
  `(time, insert_id, event, distinct_id)` ordering, and actionable API
  errors. Configuration via `MixpanelSettings`/constructor arguments over
  `BALT_MIXPANEL_USERNAME`, `BALT_MIXPANEL_SECRET`, `BALT_MIXPANEL_PROJECT_ID`,
  and `BALT_MIXPANEL_HOST` (regional hosts), HTTP Basic auth with the
  project service account behind a stdlib `transport=` seam.
