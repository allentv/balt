# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `valkey`
and `neo4j` exemplars establish caller-declared bindings for
arbitrary-source connectors: a stream tuple on the constructor, no
`schemas.py`, pre-validation so schema drift raises with zero batches. The
`buildkite`/`google_play_console` exemplars establish declared-schema
parsing of large payloads with pyarrow rather than Python object lists.

Driver facts verified against official sources (2026-12-26):

- The official Azure Blob client is **`azure-storage-blob` on PyPI, version
  12.31.1** (released 2026-10-29), requiring Python >=3.10 — satisfied by
  this repo's `requires-python = ">=3.13"` — with runtime dependencies
  `azure-core>=1.37.0`, `cryptography`, `isodate`
  (https://pypi.org/project/azure-storage-blob; changelog:
  https://github.com/Azure/azure-sdk-for-python/blob/main/sdk/storage/azure-storage-blob/CHANGELOG.md).
- `ContainerClient(account_url, container_name, credential=None, ...)`
  builds a container-scoped client; `credential` is optional when the
  account URL already carries a SAS token, and accepts an
  `AzureNamedKeyCredential` (account name + account key)
  (https://learn.microsoft.com/en-us/python/api/azure-storage-blob/azure.storage.blob.containerclient?view=azure-python).
- `ContainerClient.list_blobs(name_starts_with=None, include=None,
  **kwargs) -> ItemPaged[BlobProperties]` performs flat-recursive listing;
  there is **no `delimiter` parameter** (verified in the current API
  reference and the SDK source, `_container_client.py`) — hierarchical
  traversal is the separate `walk_blobs(delimiter='/')`, which yields
  virtual-directory prefixes and is not needed for dataset extraction.
  `BlobProperties` expose `name`, `last_modified` (tz-aware UTC
  datetime), and `size`. Listing walkthrough:
  https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blobs-list-python.
- `ContainerClient.download_blob(name, ...) -> StorageStreamDownloader`
  with `readinto(stream)`, `readall()`, `read(size)`, and `chunks()`; blob
  **names** (str) are the supported argument (`BlobProperties` input is
  deprecated). Download guide:
  https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blob-download-python;
  API reference:
  https://learn.microsoft.com/en-us/python/api/azure-storage-blob/azure.storage.blob.storagestreamdownloader?view=azure-python.
- Parse paths verified locally against the repo's pyarrow 27.0.0:
  `pyarrow.parquet.ParquetFile.iter_batches(batch_size=..., columns=...)`
  projects declared columns per row group; `pyarrow.csv.open_csv` returns a
  streaming record-batch reader exposing `.schema`; `pyarrow.json.read_json`
  parses newline-delimited JSON into a `Table`; casts such as
  string→int64 and string→timestamp[us, UTC] succeed, and naive timestamps
  cast to tz-aware UTC.

Because the official SDK exists and is fully usable, it is the one choice
for this change — no hand-rolled Azure REST client.

## Goals / Non-Goals

**Goals:**

- An `AzureBlobConnector` with `name = "azure_blob_storage"` and
  caller-declared `AzureBlobStream(spec, prefix, format)` bindings for
  `parquet`, `jsonl`, and `csv` datasets, behaviorally isomorphic to the
  valkey connector's obligations (same error wording shape, same
  zero-batch drift guarantee, same config precedence).
- Blob-granular half-open UTC windowing on the service's `last_modified`,
  with out-of-window blobs never downloaded.
- Deterministic output: lexicographic blob order, in-file source order,
  fixed 10,000-row batches.
- Tests green with the SDK entirely faked (no live Azure, no network).

**Non-Goals:**

- No writes of any kind (no `upload_blob`, no container management), no
  Azure Blob change-feed/lease/version APIs, no ADLS Gen2 filesystem
  semantics, no `azure-identity` token credentials.
- No connection-string configuration path — account URL + optional key
  (or SAS embedded in the URL) covers the same credentials without a
  second construction path.
- No schema introspection or auto-discovery of datasets: no `schemas.py`,
  streams stay caller-declared.
- No gzip/zip decompression, no Hive-partition column inference from blob
  names, no CSV `delimiter`/quoting overrides (pyarrow defaults only).
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 10.

## Decisions

1. **Package layout follows the arbitrary-source house pattern.** New
   folder `src/balt/connectors/azure_blob_storage/` with `__init__.py`
   re-exporting only `AzureBlobConnector`, `AzureBlobStream`, and
   `AzureBlobSettings`, plus `connector.py`, `README.md`, `CHANGELOG.md`.
   **No `schemas.py`**: the house rule offers module-level `StreamSpec`
   constants *for fixed house schemas* (postgres/buildkite) or
   caller-declared bindings *for arbitrary/schemaless sources*
   (neo4j/valkey). A container holds arbitrary datasets: the fixed part is
   the format set (`parquet`/`jsonl`/`csv`), not the column set, and balt
   cannot predict columns nobody has written yet; declaring fixed specs
   per format would pin schemas to fixture data. The caller therefore
   declares each `StreamSpec` (explicit `pa.Schema`, tz-aware UTC
   timestamps per `StreamSpec.__post_init__`) and binds it with
   `AzureBlobStream(spec, prefix, format)`, validating `format` against
   `{"parquet", "jsonl", "csv"}` and rejecting duplicate/unknown stream
   names at construction, exactly like `ValkeyStream`.
2. **Driver: `azure-storage-blob` 12.31.1 behind the lazy
   `azure-blob-storage` extra (ADR 0003).** The SDK is imported inside
   `_container_client()` only, never at module import; the missing-extra
   error names `pip install "balt-etl[azure-blob-storage]"`. The extra is
   declared in `[project.optional-dependencies]`, added to `all`, and its
   pin added to `dev` (dev ships every driver today). The SDK never
   appears in `src/balt/__init__.py`, `contracts.py`, or `testing.py`, and
   core dependencies stay `pyarrow` + `pydantic-settings`.
3. **Window semantics: blob `last_modified`, half-open `[start, end)` in
   tz-aware UTC.** `list_blobs(name_starts_with=prefix)` yields
   `BlobProperties`; the connector keeps blobs satisfying
   `window.start <= last_modified.astimezone(UTC) < window.end`, bounds
   coming only from `ExtractWindow` (no wall clock, per AGENTS rule 4).
   Justification over a declared time column inside the records: (a)
   `last_modified` is the service's authoritative write time, already
   tz-aware UTC, and exists for every blob — a record-level predicate
   would force downloading and parsing *every* blob under the prefix for
   *every* window and would exclude datasets that carry no time column;
   (b) dumps are written as immutable units, so blob time ≈ data time,
   the standard object-store incremental semantics; (c) windowing needs
   zero schema knowledge, keeping one uniform rule across all three
   formats. A whole blob is selected or skipped; record-level time
   filtering does not occur, and the delta spec says so explicitly.
4. **Configuration: `AzureBlobSettings` (`pydantic-settings`) + constructor
   overrides.** Env prefix `BALT_AZURE_BLOB_`: `account_url`
   (`BALT_AZURE_BLOB_ACCOUNT_URL`, required, e.g.
   `https://<account>.blob.core.windows.net`), `container`
   (`BALT_AZURE_BLOB_CONTAINER`, required), `account_key`
   (`BALT_AZURE_BLOB_ACCOUNT_KEY`, optional). Precedence: constructor
   argument → environment → (no default for the required pair). Because
   pydantic's `ValidationError` would name fields rather than variables,
   the connector translates it at resolution time to a `ValueError`
   naming the offending variable (same shape as valkey's
   `BALT_VALKEY_URL` message). Credential building: account key set →
   `AzureNamedKeyCredential(account_name, key)` with the account name
   taken from the first DNS label of the account URL; no key →
   `credential=None`, so an embedded SAS query string (or a public
   container) authenticates. No `azure-identity` dependency.
5. **Three-phase extract: download, validate, emit.** `extract()` returns
   a generator whose body runs:
   - **Phase 1 — select and stage.** Build the client, list with
     `list_blobs(name_starts_with=prefix)`, window-filter, then `sorted`
     by blob name (the service lists lexicographically, but ordering is
     our contract, not an API courtesy). Download each selected blob once
     via `download_blob(name).readinto(...)` into a
     `tempfile.TemporaryDirectory()` (one file per blob, original name
     retained for error messages), the house pattern for intermediate
     dumps — cleanup runs in `finally` on success and failure.
   - **Phase 2 — pre-validate columns.** Read each staged file's schema
     (Parquet footer via `ParquetFile.schema_arrow.names`; CSV header via
     `open_csv(...).schema.names`; JSONL via one native `read_json` parse
     and its `schema.names`) and verify every declared source column —
     `spec.schema.names` minus a declared reserved `blob_last_modified` —
     is present in **every** selected blob. A missing column raises
     `ValueError` naming stream, column, and blob **before any batch is
     emitted** (AGENTS case 5). Because files declare columns
     structurally, absence is detected at the schema level; a null cell
     inside a present column is data and is emitted, unlike valkey's
     per-record NULL check where the source has no header to check.
   - **Phase 3 — parse, project, emit.** Re-read the staged local files
     with the format's pyarrow reader, project declared columns in
     declared order, cast to `spec.schema` (naive source timestamps are
     interpreted as UTC), fill `blob_last_modified` when declared,
     buffer rows across blobs, and yield `pa.RecordBatch` slices of
     `_BATCH_ROWS = 10_000`, flushing the final partial batch at the
     end. Zero rows ⇒ zero batches; `as_batch_reader` supplies
     `spec.schema` for the empty reader (valkey precedent). Parse
     failures (`ArrowInvalid` and friends) become `ValueError`s naming
     the stream and the blob. Whole files never become Python lists —
     Parquet streams row groups, CSV streams batches, JSONL is parsed
     once into an Arrow table and sliced.
6. **Reserved `blob_last_modified` column.** If the declared schema
   contains `blob_last_modified` (a name unlikely to collide with dataset
   columns), the connector fills it from `BlobProperties.last_modified`
   for every record; the file's own value of that name, if any, is
   ignored; if undeclared, nothing is synthesized. It gives callers
   window provenance and an idempotency key: the README recommends
   `partition_by=("blob_last_modified",)` when the dataset carries no
   date column (reruns rewrite exactly the affected partitions), or the
   dataset's own date column declared as `event_date` per house
   convention. `StreamSpec` already enforces tz-aware UTC on it.
7. **Determinism.** Selection is sorted lexicographically by blob name;
   within a file, source row order is preserved; batches are fixed at
   10,000 rows spanning blob boundaries via a buffer, so an unchanged
   container yields byte-identical batches on rerun. No wall-clock or
   iteration-order nondeterminism enters the pipeline.
8. **Failure translation.** Missing extra → `ImportError` naming
   `balt-etl[azure-blob-storage]` (raised eagerly from `extract()`).
   Listing/download failures (`azure.core.exceptions.ServiceRequestError`,
   `HttpResponseError`) → `ConnectionError("azure blob ... failed: ...")`
   chained to the original, mirroring valkey's connection/command split.
   `ResourceNotFoundError` → a `FileNotFoundError` naming the container
   (with `BALT_AZURE_BLOB_CONTAINER`) or the blob, chained to the
   original. Config errors are eager; service errors surface during
   consumption — same shape as neo4j/valkey.
9. **Tests fake the SDK at one seam.** The connector obtains its client
   from a module-level `_container_client(...)` factory; tests monkeypatch
   it with an in-memory fake exposing `list_blobs(name_starts_with=...)`
   and `download_blob(name)` returning a downloader whose `readinto`
   writes fixture bytes — no live Azure, no network, no credentials. The
   five mandated cases (populated window via
   `assert_connector_contract`, empty window, idempotent rerun, error
   handling for missing extra/bad config/service failure, schema drift
   both directions) plus lexicographic ordering under shuffled listings,
   format dispatch, prefix scoping, reserved-column fill, config
   precedence, and batching at `_BATCH_ROWS=2` live in
   `tests/test_azure_blob_storage_connector.py`; the contract gate gets an
   `_azure_blob_storage_contract_case` factory in `_FACTORIES` of
   `tests/test_connector_contract_gate.py`.
10. **Independent duplication, by house precedent.** No shared base class,
    no shared helpers, no cross-imports with any other connector package
    (`postgres`/`redshift`, `valkey`/`redis` precedent); a future or
    concurrent Google Cloud Storage connector duplicates this logic
    independently rather than coupling the two.
11. **House-constraint compliance summary.** Structural `Connector`
    protocol only (no base classes, no registries); bounds only from
    `ExtractWindow` in half-open tz-aware UTC; caller-declared schemas
    chosen over `schemas.py` per the arbitrary-source rule (Decision 1);
    SDK behind the `balt-etl[azure-blob-storage]` extra, lazily imported,
    confined to this package (ADR 0003); no cross-connector shared code;
    per-connector env settings via pydantic-settings naming their
    variables; chained `ConnectionError`s preserving originals; the five
    required test cases with a faked SDK plus README/CHANGELOG and the
    contract-gate factory.

## Risks / Trade-offs

- **Whole-window staging on disk before the first byte is emitted**: the
  zero-batch drift guarantee requires validating every selected blob's
  columns before emission, so the window's bytes land in a
  `TemporaryDirectory` first. Disk is bounded by the orchestrator's
  window slicing; cleanup is guaranteed by `finally`.
- **JSONL (and, on failure, any format) is parsed twice**: once to
  validate column presence, once to emit. The second pass reads local
  temp files with native parsers (no network), trading CPU for the
  zero-batch guarantee — the same validate-then-emit trade-off valkey
  makes in memory.
- **Blob overwrite resets `last_modified`**: rewriting a blob moves it
  into a later window. The idempotency contract is scoped to unchanged
  containers, and reruns reconcile via `overwrite_partition`.
- **Record-level time windows are not supported**: callers needing
  event-time filtering inside a dump must window the dumps' write cadence
  or post-filter downstream; accepted to keep one uniform rule across
  arbitrary datasets (Decision 3).
- **CSV/JSONL type inference can disagree with the declared schema**:
  casts that cannot succeed raise naming the stream and the blob;
  Parquet is checked against its embedded types. The caller widens the
  declared type rather than the connector guessing.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `azure-blob-storage` extra to
`pyproject.toml`, and archives the change.
