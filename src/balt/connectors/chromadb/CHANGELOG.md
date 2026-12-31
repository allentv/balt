# Changelog — Chromadb connector

Notable changes to `balt.connectors.chromadb`, newest first.

## [Unreleased]

### Added

- Initial implementation: `ChromadbConnector` extracting window-bounded,
  fixed-schema record streams from a Chroma server — caller-declared
  `ChromadbStream` bindings (`collection_pattern` glob, `time_field`,
  `time_encoding` of `epoch_seconds`/`epoch_millis`/`iso8601`),
  configuration from `BALT_CHROMADB_HOST`/`PORT`/`SSL`/`TOKEN`/`TENANT`/
  `DATABASE` with constructor overrides, lazy `chromadb` import behind the
  `balt-etl[chromadb]` extra with a token-auth `HttpClient`, paged
  read-only reads with `include=["documents", "metadatas"]` (embeddings
  never requested), reserved-column projection, two-phase validate-then-emit
  drift guarantees, deterministic `(collection, id)` ordering, and chained
  `ConnectionError` translation for connection and read failures.