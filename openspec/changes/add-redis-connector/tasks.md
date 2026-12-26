# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/redis/` with `__init__.py`
      re-exporting `RedisConnector`, `RedisStream`, plus
      `README.md`/`CHANGELOG.md` matching the valkey connector layout (no
      `schemas.py` — streams are caller-declared bindings) — verify the
      package imports (`python -c "from balt.connectors.redis import
      RedisConnector, RedisStream"`).
- [ ] 1.2 Declare `RedisStream(spec, pattern, time_field, time_encoding)`
      validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}` and the constructor
      `RedisConnector(*, streams: tuple[RedisStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: a bad
      `time_encoding` is rejected at construction, unknown extract stream
      names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client: `RedisSettings`
      (`BALT_REDIS_URL`, default `redis://localhost:6379/0`),
      constructor `url` override, lazy `redis` import raising
      `ImportError` naming `balt-etl[redis]`, client built per extract
      with `decode_responses=True` and closed on every path, invalid-URL
      errors naming `BALT_REDIS_URL`, connection/command failures
      translated to chained builtin `ConnectionError`s (never the
      shadowing `redis.exceptions.ConnectionError`) — verify with tests:
      env-only resolution, constructor overrides env, default URL used
      when neither is set, missing extra names `balt-etl[redis]`,
      unreachable server preserves the original failure.
- [ ] 2.2 Implement the keyspace pipeline per design.md: `scan_iter(match=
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
- [ ] 2.3 Write `tests/test_redis_connector.py` with a fake client
      implementing `scan_iter`/`type`/`hmget`/`get` covering the five
      required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/bad URL/connection failure, schema drift:
      added source field leaves the stream unchanged and declared column
      missing from an in-window record raises with zero batches) plus
      SCAN repetition dedupe and sort determinism, key-type dispatch,
      window conversion, config precedence, and batching — verify
      `pytest tests/test_redis_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `RedisConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `RedisConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `redis = ["redis>=8.2.1"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"redis>=8.2.1"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error. (The
      `redis` 8.2.1 floor declares Python >=3.11, which the repo's
      `requires-python` floor satisfies.)

## 4. Independent-duplicate check

- [ ] 4.1 Verify no shared code creeps in per design Decision 7: grep
      `src/balt/connectors/redis/` for imports of
      `balt.connectors.valkey` (and vice versa) and confirm there is no
      shared helper module between the two connectors — the duplication
      is intentional house precedent (postgres/redshift).

## 5. Docs

- [ ] 5.1 Expand `src/balt/connectors/redis/README.md` (install
      `pip install "balt-etl[redis]"`, `BALT_REDIS_URL` with the
      `redis://` scheme, stream binding with `pattern`/`time_field`/
      `time_encoding`, key-type dispatch table, usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env var implemented in task 2.1.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
