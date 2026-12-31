# Changelog — Google Cloud Storage connector

## Unreleased

- Initial release: window-bounded blob extraction from Google Cloud Storage
  datasets (Parquet, JSONL, CSV declared per stream, never sniffed) over the
  official `google-cloud-storage` client — blob-`updated` half-open window
  semantics, prefix/suffix blob selection with marker-blob exclusion,
  two-phase validate-then-emit with zero-batch schema-drift guarantees,
  lexicographic blob-name ordering, `BALT_GCS_*` configuration with
  Application Default Credentials fallback, and the
  `google-cloud-storage` install extra.
