# Changelog — Zoom connector

Notable changes to `balt.connectors.zoom`, newest first.

## [Unreleased]

### Added

- Initial revision: `ZoomConnector` with three fixed streams (`users`,
  `meetings`, `recordings`) declared as frozen `StreamSpec` constants
  (`ZOOM_USERS_SPEC`, `ZOOM_MEETINGS_SPEC`, `ZOOM_RECORDINGS_SPEC`);
  half-open window extraction driven solely by `ExtractWindow` with
  client-side boundary filtering, window-derived date-range pre-slicing and
  identity dedupe for the recordings endpoint, per-user enumeration for the
  meetings and recordings endpoints, `next_page_token` pagination at
  `page_size=300`, spec-driven projection with zero-batch drift validation,
  deterministic per-stream ordering, and `_BATCH_ROWS` batching. Config is a
  bearer token from `access_token=` or `BALT_ZOOM_ACCESS_TOKEN`
  (`ZoomSettings`); HTTP is stdlib `urllib` behind an injectable
  `transport=` seam — no new dependency.
