# Changelog — PostHog connector

Notable changes to `balt.connectors.posthog`, newest first.

## [Unreleased]

### Added

- Initial implementation: `PostHogConnector` exposing the `events` stream
  (window-bounded raw event rows — `event_date`, `timestamp`, `uuid`,
  `event`, `distinct_id`, nullable `session_id`, compact-JSON `properties` —
  keyset-paginated without `OFFSET`, ordered by `(timestamp, uuid)`) and the
  `active_users` stream (daily `uniq(distinct_id)` counts windowed by UTC
  midnight, ordered by `event_date`), both as frozen `StreamSpec`s with
  `overwrite_partition` keyed on `event_date`. Query-API extraction via
  stdlib HTTP behind a `transport=` seam, `PostHogSettings`
  (`BALT_POSTHOG_API_KEY` / `BALT_POSTHOG_PROJECT_ID` / `BALT_POSTHOG_HOST`,
  constructor overrides, errors naming the missing variable), and actionable
  `PostHogApiError`s for 4xx/5xx responses.
