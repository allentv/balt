# Changelog — SafetyCulture connector

Notable changes to `balt.connectors.safetyculture`, newest first.

## [Unreleased]

### Added

- Initial release: `SafetyCultureConnector` extracting window-bounded,
  fixed-schema inspection metadata from the SafetyCulture (Mitti)
  inspections data feed at `GET https://api.mitti.com/feed/inspections`
  with `modified_after`/`modified_before` window mapping, `archived=both`
  and `completed=both` inclusion flags, `metadata.next_page` cursor
  pagination followed verbatim, exact half-open `[start, end)` boundary
  filtering on `modified_at`, ascending ordering with `inspection_id`
  tie-break, and one `inspections` stream (`overwrite_partition` keyed on
  the derived `event_date`). Configuration via `BALT_SAFETYCULTURE_API_TOKEN`
  and `BALT_SAFETYCULTURE_BASE_URL` (default `https://api.mitti.com`),
  Bearer-token authentication, and stdlib HTTP behind an injectable
  `transport=` seam. Standard connector layout introduced: `__init__.py`
  (public re-exports), `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
- Environment configuration composed with `SafetyCultureSettings`, a
  `pydantic-settings` `BaseSettings` class: `api_token` maps to
  `BALT_SAFETYCULTURE_API_TOKEN`, `base_url` maps to
  `BALT_SAFETYCULTURE_BASE_URL`, both field descriptions name their
  variables, and explicit constructor arguments still win over the
  environment.
