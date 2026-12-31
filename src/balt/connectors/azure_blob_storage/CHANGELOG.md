# Changelog — Azure Blob connector

Notable changes to `balt.connectors.azure_blob_storage`, newest first.

## [Unreleased]

### Added

- Initial implementation: `AzureBlobConnector` with caller-declared
  `AzureBlobStream(spec, prefix, format)` bindings for `parquet`, `jsonl`,
  and `csv` datasets; blob-granular half-open UTC windowing on the blob's
  `last_modified` (bounds only from `ExtractWindow`); a three-phase extract
  that stages the window's blobs in a temporary directory, validates every
  declared column across all selected blobs before the first batch (schema
  drift raises with zero batches), then parses, projects, and casts to the
  declared schema in deterministic 10,000-row batches in lexicographic blob
  and in-file source order; the reserved `blob_last_modified` provenance
  column; `AzureBlobSettings` over `BALT_AZURE_BLOB_ACCOUNT_URL`,
  `BALT_AZURE_BLOB_CONTAINER`, and `BALT_AZURE_BLOB_ACCOUNT_KEY` with
  constructor overrides and errors naming the offending variable; lazy
  `azure-storage-blob` behind the `azure-blob-storage` extra (import error
  naming `balt-etl[azure-blob-storage]`); chained `ConnectionError`/
  `FileNotFoundError` translation for service failures; the five-case test
  suite in `tests/test_azure_blob_storage_connector.py` with the SDK faked
  at the `_container_client` seam, plus the contract case at
  `tests/contract_cases/azure_blob_storage.py`.
