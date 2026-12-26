# Changelog — Ashby connector

Notable changes to `balt.connectors.ashby`, newest first.

## [Unreleased]

### Added

- Initial release: `AshbyConnector` extracting the window-bounded
  `applications` stream from `POST /application.list` and the
  `interview_schedules` stream from `POST /interviewSchedule.list` (HTTP
  Basic auth over `BALT_ASHBY_API_KEY` and `BALT_ASHBY_BASE_URL`, cursor
  pagination, exact client-side `[start, end)` filtering on `updatedAt`
  since the endpoints expose no server-side time filter, deterministic
  ordering, nested `interviewEvents` preserved as a JSON string column,
  spec-driven projection). Standard connector layout introduced by this
  change: `__init__.py` (public re-exports), `schemas.py` (fixed
  `StreamSpec`s), `connector.py` (implementation), `README.md`, and this
  `CHANGELOG.md`.
