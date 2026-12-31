# Proposal

## Why

Google Cloud Storage is a widely used object store, but balt has no GCS
source: teams whose datasets (Parquet, JSONL, CSV) live in a bucket must
export manually before balt can load their data. This change adds a
connector that extracts window-bounded, fixed-schema record streams from
bucket datasets so pipelines can load GCS data into Iceberg, Delta, or flat
files.

## What Changes

- New connector package `src/balt/connectors/google_cloud_storage/` with the
  standard connector layout: `__init__.py` re-exporting
  `GoogleCloudStorageConnector` and `GoogleCloudStorageStream`,
  `connector.py`, `README.md`, `CHANGELOG.md` (no `schemas.py` — streams are
  caller-declared bindings, the neo4j/valkey pattern for arbitrary,
  schemaless sources; a bucket holds arbitrary datasets, so there are no
  fixed house schemas to declare).
- `GoogleCloudStorageConnector(*, streams, ...)` implements the structural
  Connector protocol: list the configured bucket under the configured prefix
  with `bucket.list_blobs(prefix=...)`, keep blobs whose `updated` timestamp
  falls in the half-open window `[start, end)` (tz-aware UTC, bounds from
  `ExtractWindow` only), parse each selected blob as its stream's declared
  format (parquet | jsonl | csv) with pyarrow, project onto the declared
  `StreamSpec` schema, and emit streaming `pa.RecordBatch`es in deterministic
  lexicographic blob-name order.
- Configuration via `BALT_GCS_BUCKET` (required),
  `BALT_GCS_PREFIX` (default `""`), `BALT_GCS_PROJECT`, and
  `BALT_GCS_CREDENTIALS` (optional service-account JSON path, falling back to
  Application Default Credentials); constructor arguments override the
  environment, and config errors name the environment variable.
- The official `google-cloud-storage` client (verified current version
  3.18.2) ships behind a new `google-cloud-storage` optional extra added to
  `[project.optional-dependencies]`, `all`, and `dev`; missing-extra errors
  name `balt-etl[google-cloud-storage]` (ADR 0003). The SDK is imported
  lazily inside the connector package only — never in
  `src/balt/__init__.py`, `contracts.py`, or `testing.py`.
- Unit tests in `tests/test_google_cloud_storage_connector.py` using
  `assert_connector_contract` with a faked storage client, covering the five
  required cases plus blob selection (prefix/suffix/window), lexicographic
  ordering determinism, format parsing, projection/casting, and config
  precedence, plus a `GoogleCloudStorageConnector` factory registered in the
  contract gate.

## Capabilities

### New Capabilities

- `connectors/google-cloud-storage` — window-bounded extraction from Google
  Cloud Storage datasets: window semantics on blob metadata, prefix/suffix
  blob selection, format parsing and schema projection, configuration,
  zero-row streams, deterministic lexicographic reruns, credential/connection
  failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol, `ExtractWindow`, and
  stream-schema-projection rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract, so no protocol obligation changes.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the release workflow; this change only adds the optional
  `google-cloud-storage` extra to `[project.optional-dependencies]`, `all`,
  and `dev`, plus the connector package and tests.
- **Files:** new `src/balt/connectors/google_cloud_storage/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_google_cloud_storage_connector.py`, the contract case at `tests/contract_cases/google_cloud_storage.py`, and the `google-cloud-storage`
  extra lines in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `google-cloud-storage` client is a lazy optional extra.
