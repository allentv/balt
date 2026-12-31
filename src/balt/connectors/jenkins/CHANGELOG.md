# Changelog — Jenkins connector

Notable changes to `balt.connectors.jenkins`, newest first.

## [Unreleased]

### Added

- Initial revision: the `builds` stream extracted from the read-only remote
  access API (`GET /api/json?tree=jobs[name]` job enumeration with `fnmatch`
  selection, `allBuilds[...]{M,N}` newest-first range paging with a
  window-boundary stop), HTTP Basic API-token auth over stdlib `urllib`
  behind a `transport=` seam (`BALT_JENKINS_URL`/`BALT_JENKINS_USER`/
  `BALT_JENKINS_TOKEN` via `JenkinsSettings`), exact half-open `[start, end)`
  windowing on build `timestamp`, spec-driven projection with derived
  `event_date` partitioning, and the standard package layout (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, and this `CHANGELOG.md`).
