# Changelog — OneSignal connector

Notable changes to `balt.connectors.onesignal`, newest first.

## [Unreleased]

### Added

- Initial release: `OnesignalConnector` extracting two window-bounded
  fixed-schema streams from the OneSignal REST API — `devices` from the
  asynchronous CSV export (`POST /players/csv_export` → poll `csv_file_url`
  while 404 `NoSuchKey` → download gzip CSV → `csv.DictReader`, windowed
  client-side on `created_at`) and `notifications` from
  `GET /notifications` with `time_offset` cursor pagination seeded one
  millisecond before `window.start`, ascending `send_after`, and an early
  stop at `window.end`. Exact half-open `[start, end)` windowing, buffering
  before emission with deterministic ordering (window timestamp then id,
  NULLs first) in batches of 10,000, `Authorization: Key` auth, and
  `BALT_ONESIGNAL_APP_ID` / `BALT_ONESIGNAL_REST_API_KEY` configuration.
  HTTP is the standard library behind an injectable `transport=` seam; poll
  pacing uses an injectable `sleeper=`. Standard connector layout
  introduced: `__init__.py` (public re-exports), `schemas.py`,
  `connector.py`, `README.md`, and `CHANGELOG.md`.
- Environment configuration composed with `OnesignalSettings`, a
  `pydantic-settings` `BaseSettings` class: `app_id`/`rest_api_key` map to
  `BALT_ONESIGNAL_APP_ID`/`BALT_ONESIGNAL_REST_API_KEY`, every field
  description names its variable, and an explicit constructor value still
  wins over the environment.
