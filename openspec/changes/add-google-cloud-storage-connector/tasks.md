# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/google_cloud_storage/` with
      `__init__.py` re-exporting `GoogleCloudStorageConnector`,
      `GoogleCloudStorageStream`, plus `README.md`/`CHANGELOG.md` matching
      the valkey connector layout (no `schemas.py` — streams are
      caller-declared bindings per design.md decision 2) — verify the
      package imports (`python -c "from balt.connectors.google_cloud_storage
      import GoogleCloudStorageConnector, GoogleCloudStorageStream"`).
- [ ] 1.2 Declare `GoogleCloudStorageStream(spec, format, prefix="",
      suffix=None)` validating `format` against `{"parquet", "jsonl",
      "csv"}` and defaulting `suffix` to `.parquet`/`.jsonl`/`.csv`, plus
      the constructor `GoogleCloudStorageConnector(*, streams: tuple[...],
      bucket=None, prefix="", project=None, credentials_path=None)` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      format is rejected at construction, unknown extract stream names
      raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution per design.md decision 5:
      `GoogleCloudStorageSettings` (`BALT_GCS_BUCKET` required,
      `BALT_GCS_PREFIX` default `""`, `BALT_GCS_PROJECT`,
      `BALT_GCS_CREDENTIALS` optional key-file path) with constructor
      arguments overriding the environment, missing bucket naming
      `BALT_GCS_BUCKET`, unreadable credentials file naming
      `BALT_GCS_CREDENTIALS`, ADC fallback when unset — verify with
      tests: env-only resolution, constructor overrides env, both error
      messages name the right variable, ADC path used when
      `BALT_GCS_CREDENTIALS` is unset.
- [ ] 2.2 Implement the lazy SDK boundary: `google-cloud-storage` imported
      inside the client factory only, missing extra raising `ImportError`
      naming `pip install "balt-etl[google-cloud-storage]"` (ADR 0003), the
      client built per extract and never imported in
      `src/balt/__init__.py`, `contracts.py`, or `testing.py` — verify with
      tests: the missing-extra error names `balt-etl[google-cloud-storage]`;
      `grep` confirms the SDK appears only under this connector package.
- [ ] 2.3 Implement the extraction pipeline per design.md decisions 3–4:
      `bucket.list_blobs(prefix=base+stream.prefix)` in service lexicographic
      order, suffix filter, half-open `start <= blob.updated < end` filter
      against tz-aware UTC (no wall-clock reads), per-blob parse via
      `blob.open("rb")` in the declared format with pyarrow, projection and
      cast onto `spec.schema` (extra columns dropped, naive timestamps
      interpreted as UTC), missing declared column raising naming
      stream/column/blob with zero batches, malformed blob raising naming
      the blob, two-phase validate-then-emit with `from_pylist`/table
      batches sliced to 10,000 rows — verify with tests: boundary blobs kept
      and dropped, all three formats select and parse the same window,
      listing pagination yields each blob once, batching at
      `_BATCH_ROWS=2` flushes multiple batches.
- [ ] 2.4 Translate service failures: listing/download/credential-exchange
      failures raise `ConnectionError` chained to the original SDK
      exception, config errors stay `ValueError`s naming the environment
      variable — verify with tests: fake client raising on `list_blobs`
      preserves `__cause__`; unreachable-endpoint failure surfaces the
      original error text.

## 3. Five-case test suite

- [ ] 3.1 Write `tests/test_google_cloud_storage_connector.py` with a fake
      storage client (blobs carrying name/`updated`/payload; `open("rb")`
      yielding bytes) covering the five required cases: populated window via
      `assert_connector_contract`, empty (zero-row) window, idempotent
      rerun of the same `ExtractWindow`, error handling (missing extra /
      config error / service failure), schema drift (extra source column
      leaves the stream unchanged; declared column missing from a selected
      blob raises naming stream/column with zero batches) — verify
      `pytest tests/test_google_cloud_storage_connector.py` passes.
- [ ] 3.2 Add the supporting cases: prefix composition
      (`BALT_GCS_PREFIX` + stream prefix), suffix filtering of marker
      blobs, lexicographic emit order, format-declared-not-guessed parse
      failure, config precedence, and projection/cast behavior — verify
      `pytest tests/test_google_cloud_storage_connector.py` passes.

## 4. Contract gate and dependencies

- [ ] 4.1 Register a `GoogleCloudStorageConnector` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, monkeypatching the client
      factory seam with a populated fake — verify the gate collects
      `GoogleCloudStorageConnector` and its canonical-window contract
      passes.
- [ ] 4.2 Add `google-cloud-storage = ["google-cloud-storage>=3.18.2"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"google-cloud-storage>=3.18.2"` to `dev` in `pyproject.toml` —
      verify the file parses and the extra name matches the missing-extra
      error. (Core dependencies stay `pyarrow` + `pydantic-settings`; the
      SDK lives only inside `src/balt/connectors/google_cloud_storage/`.)

## 5. Docs

- [ ] 5.1 Expand `src/balt/connectors/google_cloud_storage/README.md`
      (install `pip install "balt-etl[google-cloud-storage]"`, the four
      `BALT_GCS_*` variables with ADC fallback, stream binding with
      `format`/`prefix`/`suffix`, blob-`updated` window semantics,
      usage snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env vars implemented in task 2.1.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
