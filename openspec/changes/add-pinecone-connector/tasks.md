# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/pinecone/` with `__init__.py`
      re-exporting `PineconeConnector`, `PineconeStream`,
      `PineconeSettings`, plus `README.md`/`CHANGELOG.md` matching the
      valkey connector layout (no `schemas.py` — streams are
      caller-declared bindings) — verify the package imports
      (`python -c "from balt.connectors.pinecone import PineconeConnector,
      PineconeStream, PineconeSettings"`).
- [ ] 1.2 Declare `PineconeStream(spec, time_field, time_encoding,
      prefix=None)` validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}` and the schema
      (string `id` column, tz-aware timestamp `time_field` column), plus
      the constructor `PineconeConnector(index=None, *, api_key=None,
      environment=None, namespace=None, streams: tuple[PineconeStream, ...])`
      with duplicate/unknown stream-name rejection — verify with tests: a
      bad encoding or missing `id`/`time_field` column is rejected at
      construction naming the stream, unknown extract stream names raise
      listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client: `PineconeSettings`
      (`BALT_PINECONE_API_KEY` and `BALT_PINECONE_INDEX` required,
      `BALT_PINECONE_ENVIRONMENT` optional control-plane host,
      `BALT_PINECONE_NAMESPACE` defaulting to the default namespace) with
      constructor overrides, lazy `pinecone` import raising `ImportError`
      naming `pip install "balt-etl[pinecone]"`, `Pinecone(api_key=...,
      host=...)` built per extract with `pc.index(name=...)` resolved once
      and `index.close()` on every path, missing-config errors naming the
      `BALT_PINECONE_*` variables, `NotFoundError` resolving the index
      naming `BALT_PINECONE_INDEX`, and connection/timeout/API failures
      translated to chained `ConnectionError`s — verify with tests:
      env-only resolution, constructor overrides env, missing api key and
      missing index each name their env var, missing extra names
      `balt-etl[pinecone]`, unreachable service preserves the original
      failure.
- [ ] 2.2 Implement the extraction pipeline per design.md: server-side
      window filter per encoding (`$and` of widened `$gte`/`$lt` range for
      `epoch_seconds`/`epoch_millis`, `$exists` for `iso8601`) passed to
      `fetch_by_metadata` with `namespace` and `limit=10_000`, pagination
      via `pagination.next`, record-id dedupe into a dict, client-side
      id-prefix scoping, authoritative half-open `[start, end)` check with
      encoding conversion (missing time field excluded, unparseable value
      raising naming stream and id), projection of the record id plus
      declared metadata columns only (vector values never read),
      pre-validation raising naming stream/columns with zero batches,
      sort by record id, `from_pylist` slices of 10,000 rows, read-only
      calls only — verify with tests: boundary records kept/dropped, all
      three encodings select the same window, server filter shapes match
      design for each encoding, prefix excludes non-matching ids, page
      overlap dedupes, batching at `_BATCH_ROWS=2` flushes multiple
      batches.
- [ ] 2.3 Write `tests/test_pinecone_connector.py` with a fake
      `pinecone.Pinecone` whose fake index implements
      `fetch_by_metadata`/`close` and raises on any mutating call, covering
      the five required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/bad config/service failure, schema drift:
      added metadata field leaves the stream unchanged and declared column
      missing from an in-window record raises with zero batches) plus
      pagination dedupe and id-sort determinism, prefix scoping, filter
      construction, config precedence, and batching — verify
      `pytest tests/test_pinecone_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `PineconeConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      `pinecone.Pinecone` seam with a populated fake — verify the gate
      collects `PineconeConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Add `pinecone = ["pinecone>=11.1.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"pinecone>=11.1.0"` to `dev` in `pyproject.toml` (the only pyproject
      edit, performed at implementation time) — verify the file parses, the
      floor resolves under the repo's `requires-python`, and the extra name
      matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/pinecone/README.md` (install
      `pip install "balt-etl[pinecone]"`, the `BALT_PINECONE_API_KEY` /
      `BALT_PINECONE_INDEX` / `BALT_PINECONE_ENVIRONMENT` /
      `BALT_PINECONE_NAMESPACE` variables, stream binding with
      `time_field`/`time_encoding`/`prefix`, window-filter and read-only
      semantics, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env vars
      implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
