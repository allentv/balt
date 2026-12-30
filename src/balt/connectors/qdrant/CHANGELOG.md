# Changelog — Qdrant connector

Notable changes to `balt.connectors.qdrant`, newest first.

## [Unreleased]

### Added

- Initial implementation: `QdrantConnector` with caller-declared
  `QdrantStream(spec, collection, time_field, time_encoding)` bindings,
  configuration from `BALT_QDRANT_URL` / `BALT_QDRANT_API_KEY` with
  constructor overrides, the lazy `qdrant-client` import behind the
  `balt-etl[qdrant]` extra, payload-only read-only scroll extraction with
  half-open window filtering over `epoch_seconds` / `epoch_millis` /
  `iso8601` time encodings, two-phase validate-then-emit batching (10,000
  rows) in point-id order, and chained error translation
  (`qdrant connection failed` / `qdrant command failed`).
