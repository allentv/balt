# Changelog — Typeform connector

Notable changes to `balt.connectors.typeform`, newest first.

## [Unreleased]

### Added

- Initial release: `TypeformConnector` extracting window-bounded, fixed-schema
  per-form response streams from
  `GET https://api.typeform.com/forms/{form_id}/responses` with token-cursor
  pagination, exact half-open `[start, end)` boundary filtering, ascending
  (`submitted_at`, `response_id`) ordering, `BALT_TYPEFORM_TOKEN`
  configuration, and stdlib HTTP behind an injectable `transport=` seam.
  Streams bind via `forms={"<stream>": "<form-id>"}` — one response stream
  per configured form. Standard connector layout introduced: `__init__.py`
  (public re-exports), `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
- Environment configuration composed with `TypeformSettings`, a
  `pydantic-settings` `BaseSettings` class: `token` maps to
  `BALT_TYPEFORM_TOKEN`, its field description names the variable, and an
  explicit constructor `token` still wins over the environment.
