# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/chromadb/` with `__init__.py`
      re-exporting `ChromadbConnector`, `ChromadbStream`,
      `ChromadbSettings`, plus `README.md`/`CHANGELOG.md` matching the
      valkey connector layout (no `schemas.py` — Chroma collections are
      schemaless, streams are caller-declared bindings) — verify the
      package imports (`python -c "from balt.connectors.chromadb import
      ChromadbConnector, ChromadbStream, ChromadbSettings"`).
- [ ] 1.2 Declare `ChromadbStream(spec, collection_pattern=None,
      time_field=..., time_encoding=...)` validating `time_encoding`
      against `{"epoch_seconds", "epoch_millis", "iso8601"}` and the
      constructor `ChromadbConnector(*, streams: tuple[ChromadbStream,
      ...])` with duplicate/unknown stream-name rejection — verify with
      tests: a bad `time_encoding` is rejected at construction, unknown
      extract stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client:
      `ChromadbSettings` (`BALT_CHROMADB_HOST`, `BALT_CHROMADB_PORT`,
      `BALT_CHROMADB_SSL`, `BALT_CHROMADB_TOKEN`, `BALT_CHROMADB_TENANT`,
      `BALT_CHROMADB_DATABASE`; defaults `localhost`, `8000`, `false`,
      unset, server defaults), constructor overrides, lazy `chromadb`
      import raising `ImportError` naming `balt-etl[chromadb]`,
      `chromadb.HttpClient(...)` built per extract with token auth via
      `Settings` token-authn provider (`X-Chroma-Token`) when a token is
      set, config errors naming the offending `BALT_CHROMADB_*` variable,
      connection/read failures translated to chained `ConnectionError`s —
      verify with tests: env-only resolution, constructor overrides env,
      defaults used when neither is set, missing extra names
      `balt-etl[chromadb]`, unreachable server preserves the original
      failure and emits zero batches.
- [ ] 2.2 Implement the extraction pipeline per design.md: page
      `list_collections(limit, offset)`, case-sensitive `fnmatch`
      selection per `collection_pattern` (`None` = all), per-collection
      `collection.get(limit=..., offset=..., include=["documents",
      "metadatas"])` paging, `time_field` conversion per `time_encoding`
      with half-open `[start, end)` placement, missing-time-field
      exclusion, unparseable-time errors naming stream/collection/id,
      reserved-column projection (`collection`/`id`/`document` shadowing
      metadata), two-phase validate-then-emit with declared-column-missing
      raising naming stream/column with zero batches, records sorted by
      `(collection, id)`, `from_pylist` slices of 10,000 rows, and
      read-only method usage (no create/update/delete/reset) — verify
      with tests: boundary records kept/dropped, all three encodings
      select the same window, pattern matching and unmatched-collection
      skipping, added source metadata leaves the stream unchanged,
      batching at `_BATCH_ROWS=2` flushes multiple batches, and the fake
      client records only list/get/count calls.
- [ ] 2.3 Write `tests/test_chromadb_connector.py` with a fake client
      implementing `list_collections`/`count_collections`/
      `get_collection`/`collection.get` covering the five required cases
      (populated window via `assert_connector_contract`, empty window,
      idempotent rerun, error handling for missing extra/bad
      config/connection failure, schema drift: added source metadata
      leaves the stream unchanged and a declared column missing from an
      in-window record raises with zero batches) plus pattern selection,
      (collection, id) ordering across pages, window conversion for all
      three encodings, config precedence, and batching — verify
      `pytest tests/test_chromadb_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `ChromadbConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `ChromadbConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `chromadb = ["chromadb>=1.5.9"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"chromadb>=1.5.9"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/chromadb/README.md` (install
      `pip install "balt-etl[chromadb]"`, the `BALT_CHROMADB_*` table,
      stream binding with `collection_pattern`/`time_field`/
      `time_encoding`, reserved-column projection table, embedding
      exclusion note, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the env
      vars implemented in task 2.1.

## 5. Workflow follow-up

- [ ] 5.1 Archive the change (`openspec archive add-chromadb-connector`)
      after implementation review, and verify
      `openspec/specs/connectors/chromadb/spec.md` exists afterwards.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
