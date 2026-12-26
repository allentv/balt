# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/algolia/` with `__init__.py`
      re-exporting `AlgoliaConnector`, `AlgoliaStream`, plus
      `README.md`/`CHANGELOG.md` matching the valkey connector layout (no
      `schemas.py` — Algolia records are schemaless, streams are
      caller-declared bindings) — verify the package imports
      (`python -c "from balt.connectors.algolia import AlgoliaConnector,
      AlgoliaStream"`).
- [ ] 1.2 Declare `AlgoliaStream(spec, time_field, time_encoding,
      index=None)` validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}` and the constructor
      `AlgoliaConnector(*, streams, app_id=None, api_key=None,
      index=None)` with duplicate/unknown stream-name rejection — verify
      with tests: a bad `time_encoding` is rejected at construction,
      unknown extract stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client per design.md:
      `AlgoliaSettings` (`pydantic-settings`, `env_prefix="BALT_ALGOLIA_"`
      for app id, api key, index), constructor-override precedence,
      per-stream index resolution (`stream.index` → constructor `index` →
      `BALT_ALGOLIA_INDEX`), lazy `algoliasearch` import raising
      `ImportError` naming `balt-etl[algolia]`, `SearchClientSync` built
      per extract and `close()`d on every path, config errors naming the
      `BALT_ALGOLIA_*` env var before any network I/O, unreachable-host
      and API failures translated to chained `ConnectionError`s
      (`algolia connection failed: ...` / `algolia browse failed: ...`)
      — verify with tests: env-only resolution, constructor overrides
      env, missing app id/api key/index each name their env var, missing
      extra names `balt-etl[algolia]`, unreachable host and API error
      preserve the original failure, `close()` called on success and
      failure.
- [ ] 2.2 Implement the browse pipeline per design.md: cursor loop
      (`client.browse(index_name, browse_params=...)` following
      `response.cursor` until absent) with `query=""`,
      `attributesToRetrieve` = declared columns, `numericFilters`
      window narrowing (`<field> >= start`, `<field> < end`) for epoch
      encodings, time conversion per `time_encoding` with half-open
      `[start, end)` placement, missing-time-attribute exclusion,
      unparseable-time error naming stream and record, two-phase
      validate-then-emit with declared-column-missing raising naming
      stream/columns with zero batches, `objectID` sort, `from_pylist`
      slices of 10,000 rows — verify with tests: boundary records
      kept/dropped, all three encodings select the same window,
      numericFilters present for epoch streams and absent for `iso8601`,
      multi-page cursor continuation, batching at `_BATCH_ROWS=2` flushes
      multiple batches.
- [ ] 2.3 Write `tests/test_algolia_connector.py` with a fake client
      implementing `browse`/`close` (cursor pages, recorded
      `browse_params`, every called method recorded) covering the five
      required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/bad config/unreachable host/API error,
      schema drift: added source field leaves the stream unchanged and
      declared column missing from an in-window record raises with zero
      batches) plus cursor-loop pagination, numericFilters narrowing,
      encoding conversion, objectID sort determinism, config precedence,
      and batching — verify `pytest tests/test_algolia_connector.py`
      passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register an `AlgoliaConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `AlgoliaConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `algolia = ["algoliasearch>=4.56.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"algoliasearch>=4.56.0"` to `dev` in `pyproject.toml` — verify the
      file parses and the extra name matches the missing-extra error
      message.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/algolia/README.md` (install
      `pip install "balt-etl[algolia]"`, `BALT_ALGOLIA_APP_ID` /
      `BALT_ALGOLIA_API_KEY` / `BALT_ALGOLIA_INDEX` and the `browse`
      ACL requirement, stream binding with `index`/`time_field`/
      `time_encoding`, the read-only guarantee, server-side window
      narrowing for epoch encodings, usage snippet with `ExtractWindow`)
      and seed `CHANGELOG.md` with the initial revision entry — verify
      the README's usage snippet imports names that exist and names the
      env vars implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-algolia-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/algolia/spec.md` exists afterwards.
