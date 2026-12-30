# Changelog — Amplitude connector

Notable changes to `balt.connectors.amplitude`, newest first.

## [Unreleased]

### Added

- Initial revision: `AmplitudeConnector` with the fixed-schema `events`
  stream (`event_time`, `server_upload_time`, `event_name`, nullable
  `user_id`/`device_id`/`uuid`, `session_id` with `-1` → NULL, `platform`,
  canonical-JSON `event_properties`/`user_properties`, `insert_id`, and the
  derived `event_date` partition column) extracted from the Export API.
  Window bounds map to consecutive inclusive UTC hour slices derived only
  from `ExtractWindow`, with an exact half-open `[start, end)` trim on
  `server_upload_time`, 404 = empty hour, a 365-day span guard, ZIP/gzip
  JSONL decoding, HTTP Basic auth from `BALT_AMPLITUDE_API_KEY` /
  `BALT_AMPLITUDE_SECRET_KEY` (optional `BALT_AMPLITUDE_HOST`), deterministic
  ordering, and zero-batch failure semantics — over a stdlib `transport=`
  seam.
