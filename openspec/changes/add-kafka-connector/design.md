# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `neo4j`
exemplar establishes caller-declared bindings for arbitrary-source
connectors: a stream tuple on the constructor, no `schemas.py`, no
introspection, pre-validation so schema drift raises with zero batches; the
archived `valkey` change shows the same shape for a schemaless source and
the verified-driver-facts citation style followed below.

Driver facts verified against official sources:

- **`confluent-kafka` 2.16.2** is the current stable release of "Confluent's
  Python client for Apache Kafka" on PyPI
  (https://pypi.org/project/confluent-kafka; release notes:
  https://github.com/confluentinc/confluent-kafka-python/releases/tag/v2.16.2).
  It is a binding on the official C client librdkafka
  (https://docs.confluent.io/kafka-clients/python/current/overview.html).
- `Consumer.offsets_for_times(partitions[, timeout])` takes `TopicPartition`
  objects with the lookup timestamp in `.offset` and returns "the earliest
  offset whose timestamp is greater than or equal to the given timestamp […]
  If the provided timestamp exceeds that of the last message in the
  partition, a value of -1 will be returned"
  (https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html).
- `Consumer.assign(partitions)` "set[s] the consumer partition assignment […]
  and optionally initial offsets to start consuming from"; `Consumer.seek()`
  "may only be used to update the consume offset of an actively consumed
  partition (i.e., after `assign()`)" — same source. `Consumer(*config)`
  requires `group.id` at minimum, and `Consumer.close()` "Commits offsets,
  unless the consumer property 'enable.auto.commit' is set to False" and
  "Leaves the consumer group" — same source.
- `Message.timestamp()` returns "(timestamp type, timestamp in
  milliseconds since epoch UTC)" with types `TIMESTAMP_NOT_AVAILABLE`,
  `TIMESTAMP_CREATE_TIME`, `TIMESTAMP_LOG_APPEND_TIME`, and "the returned
  timestamp should be ignored if the timestamp type is
  `TIMESTAMP_NOT_AVAILABLE`" — same source.
- `Consumer.consume(num_messages, timeout)` returns a (possibly empty) list
  of `Message`s; with `enable.partition.eof` set, "partition EOF events will
  also be exposed as Messages with `error().code()` set to `_PARTITION_EOF`"
  — same source.
- Alternatives considered: **`kafka-python` 3.0.13**, a pure-Python client
  with an equivalent `KafkaConsumer.offsets_for_times` API
  (https://pypi.org/project/kafka-python;
  https://kafka-python.readthedocs.io/en/master/apidoc/KafkaConsumer.html),
  and **`aiokafka` 0.15.0**, an asyncio client
  (https://pypi.org/project/aiokafka/).

## Goals / Non-Goals

**Goals:**

- A `KafkaConnector` with `name = "kafka"` and caller-declared
  `KafkaStream(spec, topic)` bindings, behaviorally isomorphic to the
  neo4j/valkey connectors' obligations (same error wording shape, same
  zero-batch drift guarantee).
- Offset-bounded, half-open window extraction driven entirely by
  `ExtractWindow`, deterministic across partitions, with strictly read-only
  consumption.
- Tests green with the consumer entirely faked (no broker required).

**Non-Goals:**

- No producing, no offset commits, no consumer-group management beyond a
  throwaway per-extract group id, no exactly-once/transactional semantics.
- No topic or schema introspection, no Schema Registry deserialization (Avro
  /Protobuf values are out of scope; payload projection is JSON only).
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.
- No multi-topic patterns or consumer parallelism — one consumer per extract
  over the bound topics, partitions processed on a single thread.

## Decisions

1. **Package layout follows the neo4j/valkey pattern**: a new
   `src/balt/connectors/kafka/` folder with `__init__.py` re-exporting only
   `KafkaConnector` and `KafkaStream`, `connector.py`, `README.md`,
   `CHANGELOG.md`. **No `schemas.py`**: Kafka topics are arbitrary — every
   topic carries whatever its producers wrote, and the same topic's payload
   shape may differ per producer. That places Kafka squarely in the
   neo4j/valkey "caller-declared stream bindings" camp rather than the
   postgres/buildkite "fixed house schema constants" camp: schemas arrive
   with the caller's `StreamSpec` binding and are validated by `StreamSpec`
   itself; the connector declares nothing module-level. The contract gate
   discovers `KafkaConnector` structurally.
2. **Driver: `confluent-kafka` (extra `kafka = ["confluent-kafka>=2.16"]`,
   current stable 2.16.2).** It is the official Confluent client backed by
   librdkafka, ships binary wheels (no broker-facing pure-Python protocol
   code in-process), and the exact API this design needs is documented and
   stable: `offsets_for_times`, `assign`, `seek`, `consume`,
   `get_watermark_offsets`, `close`. `kafka-python` (3.0.13) is a viable
   synchronous pure-Python alternative with equivalent semantics, but it is
   community-maintained and adds a hand-rolled protocol stack; `aiokafka`
   (0.15.0) is asyncio-based and would force an event loop into a
   synchronous `extract()` that must return a plain streaming iterator — a
   poor fit for the house `Connector` protocol. As with valkey, there is one
   choice, no fallback.
3. **Window resolution: `offsets_for_times` per partition, then manual
   assign/seek.** For each partition of each bound topic the consumer
   resolves the start offset with
   `offsets_for_times([TopicPartition(topic, p, start_ms)])` (the timestamp
   goes in `.offset`, epoch milliseconds, derived from
   `window.start` — never wall-clock). A result of `-1` means no message at
   or after `start` in that partition (beyond the last message or empty
   partition): the partition is skipped as exhausted and never assigned.
   Remaining partitions are `assign()`ed with the resolved offsets as their
   initial offsets (equivalent to assign-then-`seek`, which the API only
   permits after `assign()`). The consumer runs with
   `enable.partition.eof=True` and no auto-commit; the consume loop pulls
   `consume(num_messages=500, timeout=1.0)` batches and, per message,
   marks a partition **done** when `error().code() == _PARTITION_EOF`, drops
   messages with `timestamp >= window.end` and **pauses** that partition
   (everything relevant after the seek point precedes it under
   per-partition timestamp ordering — see Risks), raises on any other
   `error()`, and otherwise applies the half-open filter
   `start <= ts < end` and keeps the message. The loop ends when every
   assigned partition is done or paused; the empty-poll timeout is pure I/O
   and never feeds window bounds.
4. **Two-phase extract: consume, close, validate, then emit.** `extract()`
   is a plain function, not a generator: phase 1 imports the driver lazily,
   builds settings, resolves offsets, consumes all in-window messages into a
   list of row dicts (decoding keys/values as UTF-8, rendering headers as
   compact JSON, projecting envelope and JSON payload), and closes the
   consumer in a `try/finally` the moment consumption ends or fails. Phase 2
   validates that every in-window row carries all declared payload columns
   (neo4j-style pre-validation), raising `ValueError` naming stream and
   missing column with **zero batches**; a non-JSON or tombstoned value when
   payload columns are declared raises in phase 1 with the same zero-batch
   guarantee. Phase 3 sorts rows by `(partition, offset)` and returns an
   iterator of `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices
   of `_BATCH_ROWS = 10_000`. Because nothing is yielded before phases 1–2
   finish, the consumer is **closed on every path — success, validation
   failure, or client error — before any batch exists**, even if the caller
   never iterates the result. Config/import errors raise eagerly when
   `extract()` is called; unknown stream names list the declared streams.
5. **Envelope and projection rules.** Envelope: `topic`, `partition`,
   `offset` from the message; `timestamp` from `Message.timestamp()` — ms
   since epoch UTC converted to a tz-aware UTC `datetime` (rendered as
   Arrow `timestamp("us", tz="UTC")`); `TIMESTAMP_NOT_AVAILABLE` raises
   naming stream/partition/offset (it cannot populate the envelope or the
   window test); `key`/`value` decoded as UTF-8 (tombstone → `NULL`);
   `headers` as a compact JSON **array of `[name, value]` string pairs**
   (`[]` when the message has no headers), preserving order and duplicate
   header names that a JSON object would collapse. Payload: only when the
   spec declares columns beyond the envelope is the value parsed as JSON —
   parse failure or tombstone then raises naming stream and partition/offset.
   Extra JSON keys are ignored, never widen the schema; missing declared
   columns raise in phase 2.
6. **Deterministic order across partitions.** The broker delivers across
   partitions in fetch-completion order, which is not stable, so rows are
   sorted by `(partition, offset)` before batching — a total order derived
   from the source itself. Combined with timestamp-resolved start offsets,
   an unchanged topic yields byte-identical batches on rerun (the
   idempotency contract; reconciliation on change happens downstream via
   `overwrite_partition`).
7. **Config: `KafkaSettings` (`pydantic-settings`) + constructor
   override.** `bootstrap_servers` constructor argument →
   `BALT_KAFKA_BOOTSTRAP_SERVERS` → default `localhost:9092`, plus optional
   `BALT_KAFKA_SECURITY_PROTOCOL`, `BALT_KAFKA_SASL_MECHANISM`,
   `BALT_KAFKA_SASL_USERNAME`, `BALT_KAFKA_SASL_PASSWORD` passed through to
   the client only when set (the SASL password is never logged). Values
   rejected while constructing the consumer raise errors naming the
   environment variable they came from. The consumer config always includes
   `group.id = f"balt-extract-{uuid4().hex}"` (a unique throwaway group —
   `group.id` is mandatory for `Consumer`) and `enable.auto.commit = False`.
   Connection and protocol failures translate to chained
   `ConnectionError("kafka connection failed: …")` /
   `ConnectionError("kafka consumption failed: …")` preserving the original
   exception; the missing extra raises `ImportError` naming
   `balt-etl[kafka]` (ADR 0003). The `kafka` extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev`.
8. **Read-only guarantee.** Manual `assign()` only (never `subscribe()`,
   so no rebalance ever touches a real group); `enable.auto.commit=False` —
   verified: `close()` then commits nothing; `commit()`/`store_offsets()`
   are never called anywhere in the connector. Tests assert the fake
   consumer received no `commit`/`store_offsets` call. Even the throwaway
   group id only exists because `Consumer` requires one; nothing is ever
   committed under it either.
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.kafka` and any
   other connector package (postgres/redshift precedent; valkey Decision 7
   says the same). The protocol is structural (`name`, `streams()`,
   `extract()`), so duplication over coupling is the house choice; window
   semantics (`ExtractWindow`, half-open, bounds from the window only) come
   from `src/balt/contracts.py` unchanged.
10. **Tests fake the consumer at one seam.** `tests/test_kafka_connector.py`
    monkeypatches a module-level consumer factory with an in-memory fake
    implementing `offsets_for_times`, `assign`, `pause`, `consume`
    (including `_PARTITION_EOF` events), and `close`, recording every method
    called. The five mandated cases run through
    `assert_connector_contract`; extras cover offset resolution and
    skip-exhausted behavior, half-open boundary messages, deterministic
    `(partition, offset)` ordering under interleaved delivery, envelope and
    JSON payload projection, drift (added key unchanged; missing declared
    column raises with zero batches), config precedence and env-var naming,
    missing-extra wording, close-on-every-path, the no-commit assertion, and
    batching at `_BATCH_ROWS = 2`. The contract gate registers a
    `_kafka_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and the deterministic sort — the same trade-off the
  valkey connector accepts, bounded by the orchestrator's window slicing.
  Kafka windows can be larger than keyspaces; callers should size windows
  accordingly.
- **Pausing at the first message with `timestamp >= end` assumes
  per-partition timestamps are non-decreasing**, which holds for
  `LOG_APPEND_TIME` and for producer `CREATE_TIME` in practice but is not
  broker-enforced; a producer writing an out-of-order older timestamp after
  a newer one could have that message missed. Accepted: the alternative
  (reading every partition to EOF regardless of window) fetches unboundedly
  past the window on busy topics.
- **Retention races**: if retention deletes messages between
  `offsets_for_times` and the first fetch, the broker returns an offset-
  out-of-range error, surfaced through the chained `ConnectionError`
  translation rather than silently skipping.
- **`group.id` exists at all**: librdkafka/confluent requires it even for
  manual assignment. The unique per-extract id plus no-commit means no real
  group can be affected; this is the narrowest compliant design.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `kafka` extra to `pyproject.toml`, and
archives the change.
