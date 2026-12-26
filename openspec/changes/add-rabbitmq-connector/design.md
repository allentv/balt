# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `kafka`
exemplar establishes the shape for broker sources — caller-declared bindings,
fixed envelope plus JSON payload projection, half-open window, deterministic
order — and the archived `valkey`/`neo4j` changes establish the
verified-driver-facts citation style followed below. RabbitMQ differs from
Kafka in two decisive ways: it has no offset/timestamp seek on classic
queues, and a delivery is only removed from a queue when a consumer
acknowledges it — so the read posture must be built around *never
acknowledging* rather than around seeking.

Driver facts verified against official sources:

- **`pika` 1.5.2** is the current stable release of "Pika Python AMQP Client
  Library" on PyPI (2026-12-15, BSD-3-Clause, Python >= 3.7) —
  https://pypi.org/project/pika/1.5.2/ (release notes:
  https://github.com/pika/pika/releases/tag/1.5.2).
- `pika` 1.5.0 introduced `pika.Connection`, "a connection that runs its own
  IOLoop in a background thread and offers a thread-safe blocking API",
  while `BlockingConnection` is deprecated and "will be removed in Pika
  2.0" (upgrade notes:
  https://github.com/pika/pika/releases/tag/1.5.0; adapter overview:
  https://pika.github.io/pika/latest/modules/adapters/; changelog:
  https://pika.github.io/pika/latest/changelog/).
- On the thread-safe connection, `channel.basic_get(queue,
  auto_ack=False, timeout=...)` returns `(method, properties, body)` for a
  delivered message or `(None, None, None)` when the queue has no ready
  messages; with `auto_ack=False` the caller "require[s] an explicit
  ack/nack" — an unacked delivery "will be redelivered if the connection
  closes" (https://pika.github.io/pika/latest/modules/adapters/thread_safe/;
  blocking example:
  https://pika.github.io/pika/latest/examples/blocking_basic_get/).
- RabbitMQ: "when manual acknowledgements are used, any delivery that has
  not been `basic.ack`ed is automatically requeued when the channel (or
  connection) on which the delivery happened is closed"
  (https://www.rabbitmq.com/docs/confirms); `basic.cancel` alone "does not
  discard or requeue in-flight deliveries … To requeue in-flight deliveries,
  the application must close the channel"
  (https://www.rabbitmq.com/docs/consumers).
- A requeued message "is placed back at its original position in the queue
  if possible" — i.e. if it was not concurrently delivered to another
  consumer — and re-delivered messages carry `redelivered=true`
  (https://www.rabbitmq.com/docs/reliability).
- `basic.get` is AMQP 0-9-1's synchronous pull ("get a message from a
  queue"); there is no server-side time or content filter, and the AMQP
  `BasicProperties.timestamp` field is an unsigned epoch-seconds value set
  by the publisher (AMQP 0-9-1 specification:
  https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf).
- Alternatives considered: `BlockingConnection` (deprecated in 1.5.0),
  `aio-pika` (asyncio), and a hand-rolled AMQP frame codec.

## Goals / Non-Goals

**Goals:**

- A `RabbitMQConnector` with `name = "rabbitmq"` and caller-declared
  `RabbitMQStream(spec, queue)` bindings, behaviorally isomorphic to the
  neo4j/valkey/kafka connectors' obligations (same error wording shape, same
  zero-batch drift guarantee).
- Half-open window extraction driven entirely by `ExtractWindow`, in queue
  delivery order, with a strictly non-destructive read posture: no ack, no
  nack, no publish, no declaration — the queue is left exactly as found.
- Tests green with the broker entirely faked (no RabbitMQ required).

**Non-Goals:**

- No publishing, no producer confirms, no consumer-tag management beyond
  what `basic.get` needs, no queue/exchange declaration or topology
  management, no management-plugin HTTP API.
- No Schema Registry / serialization formats: payload projection is JSON
  only, and binary bodies are out of scope for the envelope's string column
  (see Decision 6).
- No RabbitMQ Streams (the stream plugin's offset-based protocol) in this
  change — see Decision 3 for why it is the natural follow-up rather than
  the starting point.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.
- No multi-queue fan-in per stream or prefetch tuning — one connection per
  extract over the bound queue, `basic.get` pulls issued sequentially.

## Decisions

1. **Package layout follows the neo4j/valkey/kafka pattern**: a new
   `src/balt/connectors/rabbitmq/` folder with `__init__.py` re-exporting
   only `RabbitMQConnector` and `RabbitMQStream`, `connector.py`,
   `README.md`, `CHANGELOG.md`. **No `schemas.py`**: RabbitMQ queues are
   arbitrary — each queue carries whatever its producers published, and the
   same queue's payload shape may differ per producer. That places
   RabbitMQ in the neo4j/valkey/kafka "caller-declared stream bindings"
   camp rather than the postgres/buildkite "fixed house schema constants"
   camp: schemas arrive with the caller's `StreamSpec` binding and are
   validated by `StreamSpec` itself; the connector declares nothing
   module-level. The contract gate discovers `RabbitMQConnector`
   structurally.
2. **Driver: `pika` (extra `rabbitmq = ["pika>=1.5"]`, current stable
   1.5.2), using the new thread-safe `pika.Connection`.** It is the
   standard pure-Python AMQP 0-9-1 client, and the exact API this design
   needs is documented and synchronous: `Connection` /
   `ConnectionParameters` / `URLParameters`, `channel()`, and
   `basic_get(queue, auto_ack=False)` returning a plain tuple — no event
   loop in the caller, no broker-facing protocol code hand-written in
   balt. `pika.Connection` (1.5.0+) is chosen over the legacy
   `BlockingConnection` because the latter is deprecated and scheduled for
   removal in Pika 2.0, and over `aio-pika`/`SelectConnection` because both
   are callback/asyncio models that fight the synchronous `extract()` →
   streaming-iterator contract. As with kafka and valkey, there is one
   choice, no fallback.
3. **Non-destructive read: `basic_get` in manual-ack mode, never ack, close
   the connection to requeue.** The read loop calls
   `basic_get(queue, auto_ack=False)` and collects rows **without ever
   issuing `basic.ack` or `basic.nack`**; a `try/finally` closes the
   connection the moment extraction ends or fails, and the broker then
   automatically requeues every unacked delivery — verified above from the
   RabbitMQ confirms/consumers docs. This is read-only with respect to
   consumption *progress* (nothing is ever marked handled, so the backlog
   is byte-for-byte unchanged) and needs zero ack-side RPCs. Alternatives
   considered: **`auto_ack=True`** — the broker removes each message at
   delivery, i.e. a destructive drain, rejected outright; **`basic_consume`
   with manual ack + `basic.cancel`** — cancellation alone does *not*
   requeue in-flight deliveries (channel close is required anyway), the
   callback model runs deliveries on a per-channel worker thread, and
   prefetch semantics add state the pull model does not need; **per-message
   `basic_nack(requeue=True)`** — correct but an extra RPC per message
   where connection close achieves the same requeue atomically, and
   requeues race other consumers for queue position; **exchange
   eavesdropping** (declare our own exclusive auto-delete queue bound to
   the source exchange) — never touches app queues, but it *creates broker
   state* and can only see messages published while the binding exists, so
   historical windows would always come back empty and idempotent reruns of
   past windows would be impossible; **RabbitMQ Streams offset reads** —
   the closest Kafka analog (time-based offsets, retention-driven, no acks
   needed) but requires the stream plugin on the broker and a different
   client, recorded as the natural follow-up for deployments that need
   unbounded history.
4. **Window resolution is client-side on the AMQP `timestamp` property.**
   Classic queues have no time filter and no broker-assigned per-message
   time (the `timestamp` property is publisher-set, epoch seconds), so the
   connector converts it to a tz-aware UTC `datetime` (rendered as Arrow
   `timestamp("us", tz="UTC")`) and applies the half-open filter
   `[window.start, window.end)`. Bounds come only from `window` — never
   wall-clock. The loop fetches sequentially: a message with
   `timestamp < start` is skipped as pre-window backlog; the first message
   with `timestamp >= window.end` stops fetching (the frontier — queue
   delivery order is publish order in practice; see Risks); an empty
   `basic_get` (queue drained) also stops the loop; a message with no
   `timestamp` property raises naming stream and message id with **zero
   batches** (the `TIMESTAMP_NOT_AVAILABLE` analog — it cannot be windowed,
   and skipping it would silently drop data). Rejected: reading wall-clock
   to bound anything, and a per-stream configurable timestamp *header* —
   a fixed rule on the standard property keeps the capability spec stable;
   header-based event time is a recorded follow-up if deployments demand it.
5. **Two-phase extract: fetch, close, validate, then emit.** `extract()`
   is a plain function, not a generator: phase 1 lazily imports the driver,
   builds settings, connects with `URLParameters`, and runs the
   `basic_get` loop collecting every in-window row (decoding the body,
   rendering headers, projecting the envelope), with connection close in
   the `finally` the moment the loop ends or fails. Phase 2 validates that
   every in-window row carries all declared payload columns (neo4j-style
   pre-validation), raising `ValueError` naming stream and missing column
   with **zero batches**; a non-JSON or binary (`NULL`) body when payload
   columns are declared raises in phase 1 with the same zero-batch
   guarantee. Phase 3 returns an iterator of
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000` in fetch order (Decision 7). Because nothing is
   yielded before phases 1–2 finish, the connection is closed on every path
   — success, validation failure, or client error — before any batch
   exists, even if the caller never iterates the result, and every unacked
   message is already back in the queue by then. Config/import errors raise
   eagerly when `extract()` is called; unknown stream names list the
   declared streams.
6. **Envelope and projection rules.** Envelope: `queue` from the stream
   binding; `exchange` and `routing_key` from the `GetOk` method frame;
   `message_id` from `BasicProperties.message_id` (nullable); `timestamp`
   from `BasicProperties.timestamp` (required by Decision 4);
   `content_type` (nullable); `headers` from `BasicProperties.headers` as a
   compact JSON **object** (`{}` when absent — an AMQP table has unique
   keys, so unlike kafka's header array there are no duplicates to
   preserve); `body` as a UTF-8 string — an empty body decodes to the
   empty string, and a **non-UTF-8 (binary) body emits `NULL`**, mirroring
   kafka's nullable `value` and keeping binary payloads from crashing
   envelope-only extracts. Payload: only when the spec declares columns
   beyond the envelope is the body parsed as JSON — a `NULL`/binary body or
   parse failure then raises naming stream and message id (zero batches).
   Extra JSON keys are ignored, never widen the schema; missing declared
   columns raise in phase 2. `delivery_tag` and `redelivered` are
   deliberately **excluded** from the envelope: delivery tags are
   channel-scoped, and the `redelivered` flag flips to `true` for messages
   this connector itself requeued — both would make reruns differ.
7. **Deterministic order: queue delivery order, no sorting.** FIFO queue
   order is the source's own total order, and unacked messages requeue "at
   [their] original position … if possible", so an unchanged queue yields
   the same fetch order on rerun — the idempotency contract; reconciliation
   on change happens downstream via `overwrite_partition`. No sort is
   applied (sorting would fight the broker's order), and no dedupe is
   needed (fetched messages stay unacked and invisible to our own
   subsequent `basic.get` calls until the connection closes).
8. **Config: `RabbitMQSettings` (`pydantic-settings`) + constructor
   override.** `url` constructor argument → `BALT_RABBITMQ_URL` → default
   `amqp://localhost:5672/%2F` (guest access on a local broker). The URL
   carries credentials (`amqp://user:pass@host/vhost`) and is passed to
   `URLParameters` without being logged; a URL the driver rejects raises a
   config error naming `BALT_RABBITMQ_URL`. Connection and protocol
   failures translate to chained
   `ConnectionError("rabbitmq connection failed: …")` /
   `ConnectionError("rabbitmq fetch failed: …")` preserving the original
   exception; the missing extra raises `ImportError` naming
   `balt-etl[rabbitmq]` (ADR 0003). The `rabbitmq` extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev`.
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.rabbitmq` and
   any other connector package (postgres/redshift and valkey/redis
   precedent). The protocol is structural (`name`, `streams()`,
   `extract()`), so duplication over coupling is the house choice; window
   semantics (`ExtractWindow`, half-open, bounds from the window only) come
   from `src/balt/contracts.py` unchanged.
10. **Tests fake the broker at one seam.** `tests/test_rabbitmq_connector.py`
    monkeypatches a module-level connection factory with an in-memory fake
    whose channel serves canned `basic_get` tuples and records every method
    called (`basic_get`, `basic_ack`, `basic_nack`, `queue_declare`,
    `close`). The five mandated cases run through
    `assert_connector_contract`; extras cover frontier stop and pre-window
    skip, historical windows independent of current time, missing
    `timestamp` raising with zero batches, the never-ack/never-declare
    assertions, close-on-every-path, envelope and JSON payload projection
    (including binary body → `NULL` → payload error), drift (added key
    unchanged; missing declared column raises with zero batches), config
    precedence and env-var naming, missing-extra wording, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_rabbitmq_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **Fetched-but-unacked messages are invisible to other consumers while an
  extract runs**: `basic.get` with manual acks withholds each delivery
  until the connection closes and the broker requeues it. The window is
  therefore bounded by extract duration; a crashed extractor loses nothing
  (the broker requeues on connection loss) but concurrent consumers see a
  temporarily smaller ready set. Accepted — it is inherent to any
  non-destructive read of a classic queue; the alternative (exchange
  eavesdropping) cannot see history at all.
- **Requeue position can change under concurrent consumers**: messages
  return to their original position only if not delivered elsewhere in the
  meantime, so rerun determinism assumes extracts do not interleave with
  other consumers actively draining the same queue — the same class of
  assumption kafka records for retention races.
- **The frontier rule assumes queue order ≈ publish timestamp order**,
  which holds for single-producer flows but is not broker-enforced; a
  publisher writing an out-of-order older timestamp after a newer one could
  have that message missed. Accepted, exactly as kafka accepts
  per-partition timestamp ordering: the alternative (draining the whole
  queue regardless of window) fetches unboundedly past the window on busy
  queues.
- **Publisher-set timestamps are a hard requirement**: a deployment whose
  producers omit `BasicProperties.timestamp` fails extraction with an
  actionable error rather than guessing. Recorded so integrators surface
  it before first use.
- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee — the same trade-off valkey, kafka, and google_pubsub
  accept, bounded by the orchestrator's window slicing.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `rabbitmq` extra to `pyproject.toml`, and
archives the change. Recorded follow-ups (not in this change): RabbitMQ
Streams offset-based reads for deployments needing history beyond queue
backlog, and a per-stream timestamp-header binding for producers that keep
event time in headers instead of the AMQP property.
