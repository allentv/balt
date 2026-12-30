# Changelog — LaunchDarkly connector

Notable changes to `balt.connectors.launchdarkly`, newest first.

## [Unreleased]

### Added

- Initial revision: `LaunchDarklyConnector` with three fixed streams —
  `flags` (windowed on `creationDate`, `limit`/`offset` paging),
  `audit_events` (windowed on the entry `date`, `after = start − 1` /
  `before` epoch-ms bounds, `limit=20` `_links.next` pagination), and
  `environments` (audit-correlated `changed_at` via
  `spec=proj/<key>:env/*`, SDK keys never projected) — plus
  `LaunchDarklySettings` (`BALT_LAUNCHDARKLY_API_TOKEN` /
  `BALT_LAUNCHDARKLY_PROJECT_KEY`, constructor-first), raw-token
  `Authorization` + `LD-API-Version: 20240415` headers, stdlib HTTP behind a
  `transport=` seam, deterministic batch order with canonical JSON columns,
  and actionable 401/403/429/connection/JSON failure translation with no
  in-process retry. No optional extra (ADR 0003 not triggered).
