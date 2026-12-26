# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/qdrant/` with `__init__.py`
      re-exporting `QdrantConnector`, `QdrantStream`, plus
      `README.md`/`CHANGELOG.md` matching the valkey connector layout (no
      `schemas.py` — streams are caller-declared bindings, the schemaless
      pattern) — verify the package imports (`python -c "from
      balt.connectors.qdrant import QdrantConnector, QdrantStream"`).
- [ ] 1.2 Declare `QdrantStream(spec, collection, time_field,
      time_encoding)` validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}` and the constructor
      `QdrantConnector(*, streams: tuple[QdrantStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      `time_encoding` is rejected at construction, unknown extract stream
      names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client: `QdrantSettings`
      (`BALT_QDRANT_URL`, default `http://localhost:6333`;
      `BALT_QDRANT_API_KEY`, optional), constructor `url`/`api_key`
      overrides, lazy `qdrant_client` import raising `ImportError` naming
      `balt-etl[qdrant]`, client built per extract with `QdrantClient(url=...,
      api_key=...)` and closed on every path, unusable-URL errors naming
      `BALT_QDRANT_URL`, transport failures translated to chained
      `ConnectionError("qdrant connection failed: ...")` and server/command
      failures to chained `ConnectionError("qdrant command failed: ...")` —
      verify with tests: env-only resolution, constructor overrides env,
      default URL used when neither is set, missing extra names
      `balt-etl[qdrant]`, unreachable server and rejected command preserve
      the original failure via exception chaining.
- [ ] 2.2 Implement the scroll pipeline per design.md: paginate
      `scroll(collection, limit=..., offset=..., with_payload=True,
      with_vectors=False)` to `next_page_offset is None` in point-id order,
      `time_field` conversion per `time_encoding` with half-open
      `[start, end)` placement, missing-time-field exclusion,
      unparseable-time error naming the stream, two-phase validate-then-emit
      with declared-column-missing raising naming stream/columns with zero
      batches, `from_pylist` slices of 10,000 rows in collected order —
      verify with tests: boundary records kept/dropped, all three encodings
      select the same window, multi-page windows emit each point once in
      id order, vectors never reach an emitted batch, batching at
      `_BATCH_ROWS=2` flushes multiple batches.
- [ ] 2.3 Write `tests/test_qdrant_connector.py` with a fake client
      implementing `scroll`/`close` covering the five required cases
      (populated window via `assert_connector_contract`, empty window,
      idempotent rerun, error handling for missing extra/bad URL/connection
      failure/command failure, schema drift: added source payload field
      leaves the stream unchanged and declared column missing from an
      in-window record raises with zero batches) plus pagination
      determinism, window conversion, vector exclusion, config precedence,
      and batching — verify `pytest tests/test_qdrant_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `QdrantConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `QdrantConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `qdrant = ["qdrant-client>=1.21.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"qdrant-client>=1.21.0"` to `dev` in `pyproject.toml` — verify the
      file parses and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/qdrant/README.md` (install
      `pip install "balt-etl[qdrant]"`, `BALT_QDRANT_URL` /
      `BALT_QDRANT_API_KEY`, stream binding with `collection` /
      `time_field` / `time_encoding`, payload-only and read-only
      guarantees, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env vars
      implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-qdrant-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/qdrant/spec.md` exists afterwards.
