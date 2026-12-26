# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/valkey/` with `__init__.py`
      re-exporting `ValkeyConnector`, `ValkeyStream`, plus
      `README.md`/`CHANGELOG.md` matching the neo4j connector layout (no
      `schemas.py` — streams are caller-declared bindings) — verify the
      package imports (`python -c "from balt.connectors.valkey import
      ValkeyConnector, ValkeyStream"`).
- [x] 1.2 Declare `ValkeyStream(spec, pattern, time_field, time_encoding)`
      validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}` and the constructor
      `ValkeyConnector(*, streams: tuple[ValkeyStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      `time_encoding` is rejected at construction, unknown extract stream
      names raise listing the declared streams.

## 2. Connector implementation

- [x] 2.1 Implement config resolution and the lazy client: `ValkeySettings`
      (`BALT_VALKEY_URL`, default `valkey://localhost:6379/0`),
      constructor `url` override, lazy `valkey` import raising
      `ImportError` naming `balt-etl[valkey]`, client built per extract
      with `decode_responses=True` and closed on every path, invalid-URL
      errors naming `BALT_VALKEY_URL`, connection/command failures
      translated to chained `ConnectionError`s — verify with tests:
      env-only resolution, constructor overrides env, default URL used
      when neither is set, missing extra names `balt-etl[valkey]`,
      unreachable server preserves the original failure.
- [x] 2.2 Implement the keyspace pipeline per design.md: `scan_iter(match=
      pattern)` key collection with dedupe, lexicographic sort, key-type
      dispatch (hash → `hmget` declared columns only; string → `get` +
      JSON object parse; other types excluded), `time_field` conversion
      per `time_encoding` with half-open `[start, end)` placement,
      missing-time-field exclusion, unparseable-time and malformed-JSON
      errors naming the key, two-phase validate-then-emit with
      declared-column-missing raising naming stream/columns with zero
      batches, `from_pylist` slices of 10,000 rows — verify with tests:
      boundary records kept/dropped, all three encodings select the same
      window, excluded and malformed keys behave per spec, batching at
      `_BATCH_ROWS=2` flushes multiple batches.
- [x] 2.3 Write `tests/test_valkey_connector.py` with a fake client
      implementing `scan_iter`/`type`/`hmget`/`get` covering the five
      required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/bad URL/connection failure, schema drift:
      added source field leaves the stream unchanged and declared column
      missing from an in-window record raises with zero batches) plus
      SCAN repetition dedupe and sort determinism, key-type dispatch,
      window conversion, config precedence, and batching — verify
      `pytest tests/test_valkey_connector.py` passes.

## 3. Contract gate and dependencies

- [x] 3.1 Register a `ValkeyConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `ValkeyConnector` and its canonical-window contract passes.
- [x] 3.2 Add `valkey = ["valkey>=6.2.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"valkey>=6.2.0"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error. (The
      project's `requires-python` was raised to >=3.13 in this change so
      the proposed valkey 6.2.0 floor resolves; its Python >=3.11
      requirement ruled it out under the previous >=3.10 floor.)

## 4. Docs

- [x] 4.1 Expand `src/balt/connectors/valkey/README.md` (install
      `pip install "balt-etl[valkey]"`, `BALT_VALKEY_URL` with the
      `valkey://` scheme, stream binding with `pattern`/`time_field`/
      `time_encoding`, key-type dispatch table, usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env var implemented in task 2.1.

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes.
- [x] 5.2 `pyrefly check src tests` passes.
- [x] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-valkey-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/valkey/spec.md` exists afterwards.
