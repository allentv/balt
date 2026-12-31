# Changelog — Employment Hero connector

Notable changes to `balt.connectors.employment_hero`, newest first.

## [Unreleased]

### Added

- Initial revision: `EmploymentHeroConnector` extracting the window-bounded
  `employees` (half-open `updated_since` pre-filter on `updated_at`) and
  `leave_requests` (day-widened `submitted_from`/`submitted_to` pre-filter on
  `created_at`) streams from
  `GET /api/v1/organisations/{organisation_id}/…`, with exact client-side
  half-open re-checks, `page_index`/`item_per_page=100` offset pagination,
  cross-page de-duplication by `id`, deterministic `(time, id)` ordering,
  10,000-row batches, OAuth 2.0 refresh-token-grant authentication via
  `BALT_EMPLOYMENT_HERO_*` configuration loaded through a `pydantic-settings`
  `EmploymentHeroSettings` class, and stdlib-only HTTP behind an injectable
  `transport=` seam (no third-party SDK, no optional extra), introduced with
  the standard connector layout: `__init__.py`, `schemas.py`,
  `connector.py`, `README.md`, and `CHANGELOG.md`.
