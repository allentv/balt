# Changelog — LinkedIn Ads connector

Notable changes to `balt.connectors.linkedin_ads`, newest first.

## [Unreleased]

### Added

- Initial implementation: `LinkedInAdsConnector` with two fixed-schema daily
  streams (`campaigns`, `creatives`) reading the Ad Analytics finder
  (`q=analytics`, `pivot=CAMPAIGN`/`CREATIVE`, `timeGranularity=DAILY`) with
  window-derived inclusive `dateRange` plus exact client-side `[start, end)`
  filtering, the documented no-pagination/15,000-element cap enforced by
  raising with zero batches, spec-driven projection with deterministic
  (`date`, `pivot_values`) ordering, versioned/authenticated requests, and
  `pydantic-settings` configuration over `BALT_LINKEDIN_ADS_ACCESS_TOKEN`,
  `BALT_LINKEDIN_ADS_ACCOUNT_URN`, and `BALT_LINKEDIN_ADS_API_VERSION`
  (default `202601`) behind an injectable `transport=` seam.
