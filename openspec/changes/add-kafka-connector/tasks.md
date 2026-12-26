# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/kafka/` with `__init__.py`
      re-exporting `KafkaConnector`, `KafkaStream`, plus
      `README.md`/`CHANGELOG.md` matching the neo4j connector layout (no
      `schemas.py` — streams are caller-declared bindings, per design.md
      Decision 1) — verify the package imports (`python -c "from
      balt.connectors.kafka import KafkaConnector, KafkaStream"`).
- [ ] 1.2 Declare `KafkaStream(spec, topic)` and the constructor
      `KafkaConnector(*, streams: tuple[KafkaStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: unknown
      extract stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the consumer lifecycle per
      design.md Decisions 7–8: `KafkaSettings` (`pydantic-settings`;
      `BALT_KAFKA_BOOTSTRAP_SERVERS` default `localhost:9092`, optional
      `BALT_KAFKA_SECURITY_PROTOCOL`/`BALT_KAFKA_SASL_MECHANISM`/
      `BALT_KAFKA_SASL_USERNAME`/`BALT_KAFKA_SASL_PASSWORD`), constructor
      `bootstrap_servers` override, lazy `confluent_kafka` import raising
      `ImportError` naming `balt-etl[kafka]`, unique per-extract
      `group.id`, `enable.auto.commit=False`, manual `assign()` only,
      consumer closed in `try/finally` on every path, connection/protocol
      failures translated to chained `ConnectionError`s, config errors
      naming the env var — verify with tests: env-only resolution,
      constructor overrides env, default used when neither is set, missing
      extra names `balt-etl[kafka]`, close called on success and on
      failure, and no `commit`/`store_offsets` call ever issued.
- [ ] 2.2 Implement the windowed consumption loop per design.md Decision
      3: per-partition `offsets_for_times` resolution from
      `window.start` (epoch ms in `.offset`), skipping `-1` exhausted
      partitions, assign/seek to resolved offsets, `consume()` loop with
      `_PARTITION_EOF` detection, pausing partitions at the first message
      with `timestamp >= window.end`, half-open `start <= ts < end`
      filtering, `TIMESTAMP_NOT_AVAILABLE` raising naming
      stream/partition/offset — verify with tests: boundary messages
      kept/dropped at start and end, exhausted partition skipped, historical
      window independent of current time, unavailable timestamp raises with
      zero batches.
- [ ] 2.3 Implement envelope decode and two-phase validate-then-emit per
      design.md Decisions 4–5: UTF-8 key/value decode with tombstone →
      NULL, headers as compact JSON array of `[name, value]` pairs,
      envelope projection including UTC microsecond `timestamp`, JSON
      payload projection only when payload columns are declared (non-JSON
      or tombstoned value then raises), extra JSON keys never widen,
      declared column missing raises naming stream/column with zero
      batches, rows sorted by `(partition, offset)`, `from_pylist` slices
      of `_BATCH_ROWS = 10_000` — verify with tests: envelope populated per
      spec, payload projection and malformed-value errors, drift cases
      (added source key leaves the stream unchanged; missing declared
      column raises with zero batches), deterministic ordering under
      interleaved partition delivery, batching at `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_kafka_connector.py` with a fake consumer
      covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/broker failure/malformed payload, schema
      drift) plus the offsets_for_times/seek, no-commit, close-on-every-
      path, envelope/payload projection, config precedence, and batching
      assertions from tasks 2.1–2.3 — verify `pytest
      tests/test_kafka_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `KafkaConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the consumer
      factory seam with a populated fake — verify the gate collects
      `KafkaConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `kafka = ["confluent-kafka>=2.16"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"confluent-kafka>=2.16"` to `dev` in `pyproject.toml` — verify the
      file parses and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/kafka/README.md` (install
      `pip install "balt-etl[kafka]"`, `BALT_KAFKA_*` environment
      variables, `KafkaStream(spec, topic)` binding, the fixed envelope
      columns and JSON payload projection, read-only/no-commit guarantee,
      usage snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env vars implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
