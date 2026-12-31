# Changelog — Facebook Marketing connector

Notable changes to `balt.connectors.facebook_marketing`, newest first.

## [Unreleased]

### Added

- Initial revision: `FacebookMarketingConnector` (`name = "facebook-marketing"`)
  with three window-bounded object-metadata streams — `custom_audiences`
  (`/act_<id>/customaudiences`, epoch `time_created`), `ad_sets`
  (`/act_<id>/adsets`, ISO `created_time`), and `creatives`
  (`/act_<id>/ads` with a `creative{…}` expansion, keyed on the owning ad's
  `created_time` since `AdCreative` has no creation timestamp). Exact
  client-side half-open `[start, end)` filtering over full paginated scans
  (`paging.next`), deterministic (`event_date`, entity id) ordering,
  10,000-row batching, spec-driven projection that raises with zero batches on
  schema drift, and actionable Graph/HTTP error translation. Configuration via
  constructor arguments falling back to
  `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN`/`BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID`
  (`pydantic-settings`), stdlib `urllib` behind an injectable `transport=`
  seam, pinned Graph API `v27.0`.
