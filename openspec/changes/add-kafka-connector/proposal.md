# Proposal

## Why

balt extracts from databases, SaaS APIs, and files, but has no streaming-log
source: Kafka is the canonical event backbone for most data platforms, and
teams running it have no path into balt pipelines today — they must export
topics to files manually before balt can load them.

## What Changes

- Add a `kafka` source connector that extracts offset-bounded, window-bounded
  message streams from topics: for every partition of the bound topic the
  connector resolves the first offset whose message timestamp is at or after
  `window.start`, seeks there, and consumes until a message timestamp reaches
  `window.end` (half-open `[start, end)`), so reruns of an unchanged topic are
  identical.
- Caller-declared bindings mirroring the neo4j constructor shape:
  `KafkaConnector(*, streams: tuple[KafkaStream, ...])` and
  `KafkaStream(spec, topic)` — one consumer per extract, no schema
  introspection, no `schemas.py`.
- Fixed envelope columns available to every stream spec — `topic` (string),
  `partition` (int32), `offset` (int64), `timestamp` (timestamp us UTC),
  `key` (string, nullable), `headers` (string, compact JSON), `value`
  (string, nullable) — with any other declared column projected from the
  message `value` parsed as JSON: extra JSON keys never widen the schema, a
  declared payload column absent from an in-window message raises naming the
  stream/column with zero batches, and non-JSON values raise an actionable
  error when payload columns are declared.
- Strictly read-only consumption: `enable.auto.commit=False`, a unique
  per-extract `group.id`, manual partition assignment only, and no offset
  commits ever — extraction cannot disturb any consumer group's committed
  offsets.
- Configuration through `BALT_KAFKA_BOOTSTRAP_SERVERS` (default
  `localhost:9092`) plus optional `BALT_KAFKA_SECURITY_PROTOCOL`,
  `BALT_KAFKA_SASL_MECHANISM`, `BALT_KAFKA_SASL_USERNAME`,
  `BALT_KAFKA_SASL_PASSWORD`; constructor `bootstrap_servers` overrides the
  environment.
- The `confluent-kafka` driver behind a lazy optional extra
  (`kafka = ["confluent-kafka>=2.16"]`, added to `all` and `dev` in
  `pyproject.toml`), with missing-extra errors naming `balt-etl[kafka]`.
- `tests/test_kafka_connector.py` covering the five mandated cases plus
  `offsets_for_times`/seek behavior, a no-commit assertion, and
  envelope/payload projection against a faked consumer, plus a
  `_kafka_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/kafka` — offset-bounded extraction from Kafka topics: window
  semantics (half-open on broker message timestamps, skipped exhausted
  partitions), the fixed envelope and JSON payload projection rules,
  configuration, zero-row windows, deterministic reruns, read-only
  no-commit behavior, driver failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the optional `kafka` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/kafka/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`; no
  `schemas.py` — bindings are caller-declared),
  `tests/test_kafka_connector.py`, a `_kafka_contract_case` factory in
  `tests/test_connector_contract_gate.py`, and the `kafka` extra in
  `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `confluent-kafka` enters only as the optional `kafka` extra.
