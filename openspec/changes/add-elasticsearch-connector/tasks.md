# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/elasticsearch/` with `__init__.py`
      re-exporting `ElasticsearchConnector`, `ElasticsearchStream`, plus
      `README.md`/`CHANGELOG.md` matching the valkey connector layout (no
      `schemas.py` — streams are caller-declared bindings for schemaless
      documents) — verify the package imports (`python -c "from
      balt.connectors.elasticsearch import ElasticsearchConnector,
      ElasticsearchStream"`).
- [ ] 1.2 Declare `ElasticsearchStream(spec, index, time_field,
      time_encoding)` validating `time_encoding` against
      `{"epoch_seconds", "epoch_millis", "iso8601"}`, requiring a
      non-empty `index` and a `time_field` present in `spec.schema`, and
      the constructor `ElasticsearchConnector(*, streams: tuple[ElasticsearchStream, ...],
      url: str | None = None)` with duplicate/unknown stream-name
      rejection — verify with tests: a bad binding is rejected at
      construction, unknown extract stream names raise listing the
      declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the lazy client per design.md:
      `ElasticsearchSettings` (`BALT_ELASTICSEARCH_URL`, default
      `http://localhost:9200`; optional `BALT_ELASTICSEARCH_API_KEY` or
      `BALT_ELASTICSEARCH_USERNAME`/`BALT_ELASTICSEARCH_PASSWORD`),
      constructor `url` override, lazy `elasticsearch` import raising
      `ImportError` naming `balt-etl[elasticsearch]`, client built per
      extract and closed on every path, config errors naming the
      `BALT_ELASTICSEARCH_*` variables, connection failures translated to
      chained `ConnectionError("elasticsearch connection failed: ...")`
      and `ApiError`s to `ConnectionError("elasticsearch search failed:
      ...")` — verify with tests: env-only resolution, constructor
      overrides env, default URL used when neither is set, API key and
      basic auth passed through, missing extra names
      `balt-etl[elasticsearch]`, unreachable cluster preserves the
      original failure as `__cause__`.
- [ ] 2.2 Implement the PIT + `search_after` pipeline per design.md:
      `open_point_in_time(index=..., keep_alive="1m")`, search loop with
      `pit` (no `index` arg), range query on `time_field` with
      declared-encoding bounds (exact ISO 8601 UTC for `iso8601`,
      floor/ceil integers for epoch encodings), `source` projection to the
      declared columns, sort on `time_field` asc with `_shard_doc`
      tiebreaker, `search_after` continuation carrying the latest
      `pit_id`, `close_point_in_time` in `finally`, client-side exact
      `[start, end)` filter after `time_encoding` conversion, missing-time
      exclusion, unparseable-time error naming stream/field/doc `_id`,
      two-phase validate-then-emit with declared non-time column
      missing/NULL raising naming stream/column with zero batches,
      `(converted time, _id)` deterministic sort, `from_pylist` slices of
      10,000 rows — verify with tests: boundary documents kept/dropped,
      all three encodings select the same window, a multi-page window
      emits each document once in order, projected `_source` never widens
      the schema, batching at `_BATCH_ROWS=2` flushes multiple batches.
- [ ] 2.3 Write `tests/test_elasticsearch_connector.py` with a fake client
      implementing `open_point_in_time`/`search`/`close_point_in_time`
      covering the five required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun of the
      same `ExtractWindow`, error handling for missing extra/bad
      config/unreachable cluster/search failure with zero batches, schema
      drift: added source field leaves the stream unchanged and declared
      column missing from an in-window document raises with zero batches)
      plus configuration precedence and batching — verify
      `pytest tests/test_elasticsearch_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register an `ElasticsearchConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      seam with a populated fake — verify the gate collects
      `ElasticsearchConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `elasticsearch = ["elasticsearch>=9.6.2"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"elasticsearch>=9.6.2"` to `dev` in `pyproject.toml` (current
      client major 9.x only, per design.md Decision 2) — verify the file
      parses and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/elasticsearch/README.md` (install
      `pip install "balt-etl[elasticsearch]"`, `BALT_ELASTICSEARCH_URL`
      plus optional auth vars, stream binding with `index`/`time_field`/
      `time_encoding`, mapping requirements for `time_field` and
      `_source`, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env vars
      implemented in task 2.1.

## 5. Workflow follow-up

- [ ] 5.1 After implementation review, archive the change
      (`openspec archive add-elasticsearch-connector`) and verify
      `openspec/specs/connectors/elasticsearch/spec.md` exists afterwards.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
