# Proposal

## Why

Azure Blob Storage is a common landing zone for analytical dumps (Parquet,
JSONL, CSV), but balt has no object-store file source: teams must export
blobs manually before balt can load them. This change adds a connector that
extracts window-bounded, fixed-schema record streams from the datasets
stored in a container so pipelines can load blob data into Iceberg, Delta,
or flat files.

## What Changes

- New connector package `src/balt/connectors/azure_blob_storage/` with the
  standard connector layout: `__init__.py` re-exporting
  `AzureBlobConnector`, `AzureBlobStream`, and `AzureBlobSettings`,
  `connector.py`, `README.md`, `CHANGELOG.md` (no `schemas.py` — datasets
  stored in a container are arbitrary, so streams are caller-declared
  bindings per the neo4j/valkey pattern for arbitrary sources).
- `AzureBlobConnector(*, streams, account_url=None, container=None,
  account_key=None)` implements the structural Connector protocol with one
  binding per dataset: `AzureBlobStream(spec, prefix, format)` where
  `format` is `parquet`, `jsonl`, or `csv`. `extract()` lists blobs under
  the stream's prefix (`list_blobs(name_starts_with=...)`), selects the
  blobs whose `last_modified` falls in the half-open UTC window
  `[start, end)`, reads them in lexicographic name order, parses each file
  with pyarrow in batch-wise fashion, projects onto the declared schema,
  and emits deterministic 10,000-row batches preserving in-file source
  order. All selected blobs are validated for declared-column presence
  before the first batch, so schema drift raises with zero batches.
- Configuration via `BALT_AZURE_BLOB_ACCOUNT_URL`,
  `BALT_AZURE_BLOB_CONTAINER`, and `BALT_AZURE_BLOB_ACCOUNT_KEY`
  (constructor arguments win; a SAS token may instead be embedded in the
  account URL); config errors name the environment variable, and
  connection/ listing/download failures raise chained `ConnectionError`s
  preserving the original failure.
- The official `azure-storage-blob` SDK (verified current version 12.31.1)
  ships behind a new `azure-blob-storage` optional extra added to
  `[project.optional-dependencies]`, `all`, and `dev`; the SDK is imported
  lazily inside this connector package only, and missing-extra errors name
  `pip install "balt-etl[azure-blob-storage]"` (ADR 0003).
- Unit tests in `tests/test_azure_blob_storage_connector.py` with a faked
  container client (no live Azure), covering the five required cases plus
  lexicographic ordering, format dispatch, prefix scoping, the reserved
  `blob_last_modified` column, configuration precedence, and batching at
  `_BATCH_ROWS=2`, plus an `AzureBlobConnector` factory registered in the
  contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/azure-blob-storage` — window-bounded extraction from an
  Azure Blob container: blob-granular window semantics on the service's
  `last_modified`, declared file formats and schema-driven projection, a
  reserved blob-provenance column, environment configuration, zero-row
  streams, deterministic reruns, missing-dependency and service-failure
  translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and the window and
  projection rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the `azure-blob-storage` extra to `[project.optional-dependencies]`,
  `all`, and `dev` (dev ships every driver today) and the connector
  package.
- **Files:** new `src/balt/connectors/azure_blob_storage/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_azure_blob_storage_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `azure-blob-storage`
  extra lines in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`;
  `azure-storage-blob>=12.31.1` is a lazy optional extra (ADR 0003) and
  never appears in `src/balt/__init__.py`, `contracts.py`, or
  `testing.py`.
