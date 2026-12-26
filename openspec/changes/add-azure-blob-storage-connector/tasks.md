# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/azure_blob_storage/` with
      `__init__.py` re-exporting `AzureBlobConnector`, `AzureBlobStream`,
      and `AzureBlobSettings`, plus `README.md`/`CHANGELOG.md` matching
      the valkey connector layout (no `schemas.py` — streams are
      caller-declared bindings per the neo4j/valkey arbitrary-source
      pattern) — verify the package imports (`python -c "from
      balt.connectors.azure_blob_storage import AzureBlobConnector,
      AzureBlobStream, AzureBlobSettings"`).
- [ ] 1.2 Declare `AzureBlobStream(spec, prefix, format)` validating
      `format` against `{"parquet", "jsonl", "csv"}` (and rejecting a
      reserved `blob_last_modified` declared with a non-timestamp type)
      and the constructor `AzureBlobConnector(*, streams, account_url=
      None, container=None, account_key=None)` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      `format` is rejected at construction, unknown extract stream names
      raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy SDK client:
      `AzureBlobSettings` (`BALT_AZURE_BLOB_ACCOUNT_URL`,
      `BALT_AZURE_BLOB_CONTAINER`, `BALT_AZURE_BLOB_ACCOUNT_KEY`),
      constructor overrides winning over env, required-pair resolution
      errors naming the offending env var, credential building
      (`AzureNamedKeyCredential` from the account key with the account
      name taken from the URL host, otherwise `credential=None` so an
      embedded SAS authenticates), lazy `azure.storage.blob` import inside
      `_container_client()` raising `ImportError` naming
      `pip install "balt-etl[azure-blob-storage]"`, and
      `ServiceRequestError`/`HttpResponseError` translated to chained
      `ConnectionError`s with `ResourceNotFoundError` naming the missing
      container or blob — verify with tests: env-only resolution,
      constructor overrides env, missing `BALT_AZURE_BLOB_CONTAINER` named
      in the error, missing extra names `balt-etl[azure-blob-storage]`,
      unreachable account preserves the original failure.
- [ ] 2.2 Implement the three-phase extract per design.md: list via
      `list_blobs(name_starts_with=prefix)`, half-open UTC window filter
      on `last_modified` (bounds only from `ExtractWindow`), sort blob
      names lexicographically, download each selected blob once into a
      `tempfile.TemporaryDirectory()` (closed in `finally`), validate
      every declared source column (schema names minus a declared
      reserved `blob_last_modified`) across all selected blobs before any
      batch — missing column raises naming stream/column/blob with zero
      batches — then parse per format (`ParquetFile.iter_batches` with
      `columns=` projection, `pyarrow.json.read_json`,
      `pyarrow.csv.open_csv` streaming), project declared columns, cast
      to `spec.schema` with naive timestamps interpreted as UTC, fill
      `blob_last_modified` when declared, and emit buffered 10,000-row
      batches in blob/source order — verify with tests: boundary blobs
      kept/dropped, skipped blobs never downloaded, all three formats
      project identically, malformed payload raises naming the blob,
      declared column absent raises with zero batches while a null cell
      in a present column is emitted, batching at `_BATCH_ROWS=2` flushes
      multiple batches, zero-row window yields zero batches with the
      declared schema.
- [ ] 2.3 Write `tests/test_azure_blob_storage_connector.py` with a faked
      container client (monkeypatching the `_container_client` seam;
      `list_blobs` + `download_blob().readinto()`, no live Azure) covering
      the five required cases — populated window via
      `assert_connector_contract`, empty window, idempotent rerun,
      error handling for missing extra/bad config/service failure, and
      schema drift (added source field leaves the stream unchanged;
      declared column missing raises naming stream/column with zero
      batches) — plus lexicographic ordering under a shuffled listing,
      format dispatch, prefix scoping, reserved-column fill, config
      precedence, and `_BATCH_ROWS=2` batching — verify
      `pytest tests/test_azure_blob_storage_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register an `AzureBlobConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `AzureBlobConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `azure-blob-storage = ["azure-storage-blob>=12.31.1"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"azure-storage-blob>=12.31.1"` to `dev` in `pyproject.toml` —
      verify the file parses and the extra name matches the
      missing-extra error (ADR 0003: SDK stays lazy and inside this
      connector package only; core stays `pyarrow` + `pydantic-settings`).

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/azure_blob_storage/README.md`
      (install `pip install "balt-etl[azure-blob-storage]"`, the three
      `BALT_AZURE_BLOB_*` variables with SAS-in-URL alternative, stream
      binding with `prefix`/`format`, blob-granular half-open window
      semantics, reserved `blob_last_modified` and the recommended
      `partition_by`, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env vars
      implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
