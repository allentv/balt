# Changelog — Instagram connector

Notable changes to `balt.connectors.instagram`, newest first.

## [Unreleased]

### Added

- Initial revision: `InstagramConnector` with two window-bounded streams
  from the Graph API (pinned `v27.0`) — long-format `account_insights`
  (`reach`, `viewers`, `active_follower_count` via `period=day` /
  `metric_type=time_series`) and cursor-paginated `media` post metadata —
  exact client-side half-open window filtering over the inclusive
  `since`/`until` bounds, documented empty-data-set semantics (absent
  metrics yield zero rows, malformed entries raise with zero batches),
  deterministic ordering, `Authorization: Bearer` auth with
  `BALT_INSTAGRAM_ACCESS_TOKEN` / `BALT_INSTAGRAM_ACCOUNT_ID` resolution
  (constructor overrides environment), stdlib `urllib` transport behind a
  `transport=` seam, and the fixed `overwrite_partition` specs keyed on
  `event_date`.
