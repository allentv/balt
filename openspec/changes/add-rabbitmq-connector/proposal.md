# Proposal

## Why

RabbitMQ is one of the most widely deployed message brokers, but balt has no
broker source besides the in-flight Kafka work: teams with RabbitMQ backlogs
(routed events, job payloads, integration messages) must drain queues to files
manually before balt can load them — and any ad-hoc drain typically *consumes*
messages that live consumers still need. This change adds a connector that
extracts window-bounded message streams from RabbitMQ queues without ever
acking, publishing, or declaring anything.

## What Changes

- Add a `rabbitmq` source connector that extracts window-bounded message
  streams from AMQP queues: messages are fetched with `basic.get` in
  manual-ack mode and filtered client-side against the half-open interval
  `[start, end)` derived solely from `ExtractWindow` (never wall clock), so
  reruns of an unchanged queue are identical.
- Caller-declared bindings mirroring the kafka/neo4j constructor shape:
  `RabbitMQConnector(*, streams: tuple[RabbitMQStream, ...])` and
  `RabbitMQStream(spec, queue)` — no schema introspection, no `schemas.py`,
  because queue payloads are arbitrary.
- Fixed envelope columns available to every stream spec — `queue` (string),
  `exchange` (string), `routing_key` (string), `message_id` (string,
  nullable), `timestamp` (the AMQP `timestamp` property as tz-aware UTC),
  `content_type` (string, nullable), `headers` (string, compact JSON), and
  `body` (string, nullable) — with any other declared column projected from
  the message body parsed as JSON: extra JSON keys never widen the schema, a
  declared payload column absent from an in-window message raises naming the
  stream/column with zero batches, and non-JSON bodies raise an actionable
  error when payload columns are declared.
- Strictly non-destructive consumption: every fetch uses `auto_ack=False`,
  the connector never calls `basic.ack`/`basic.nack`, never publishes, and
  never declares or deletes queues/exchanges; unacked messages are
  automatically requeued by the broker when the connection closes, so the
  queue is left exactly as found.
- Window bounds come from message metadata: the publisher-set AMQP
  `timestamp` property (epoch seconds → tz-aware UTC). A message without a
  timestamp raises naming the stream and message id with zero batches.
- Configuration through `BALT_RABBITMQ_URL` (default
  `amqp://localhost:5672/%2F`) with a constructor `url` override; config
  errors name the environment variable.
- The `pika` driver behind a lazy optional extra (`rabbitmq =
  ["pika>=1.5"]`, current stable 1.5.2, added to `all` and `dev` in
  `pyproject.toml`), using the recommended thread-safe `pika.Connection`;
  missing-extra errors naming `balt-etl[rabbitmq]`.
- `tests/test_rabbitmq_connector.py` covering the five mandated cases plus
  the frontier/termination rule, a never-ack assertion, and
  envelope/payload projection against a faked channel, plus a
  `_rabbitmq_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/rabbitmq` — window-bounded, non-destructive extraction from
  RabbitMQ queues: window semantics (half-open on the AMQP `timestamp`
  property, frontier termination), the fixed envelope and JSON payload
  projection rules, configuration, zero-row windows, deterministic reruns,
  never-ack/no-declaration behavior, driver failure translation, and
  schema-drift rules.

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
  the optional `rabbitmq` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/rabbitmq/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`; no
  `schemas.py` — bindings are caller-declared),
  `tests/test_rabbitmq_connector.py`, a `_rabbitmq_contract_case` factory in
  `tests/test_connector_contract_gate.py`, and the `rabbitmq` extra in
  `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `pika` enters only as the optional `rabbitmq` extra.
