# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `kafka`
exemplar establishes the shape for streaming-log sources — caller-declared
bindings, fixed envelope plus JSON payload projection, half-open window,
deterministic order, strictly read-only consumption — and the archived
`valkey` change shows the verified-driver-facts citation style followed
below. Pub/Sub differs from Kafka in one decisive way: it has no time- or
offset-based read position for `pull` — the only cursor operation, `seek`,
mutates the subscription's acknowledgment state — so windowing must be
client-side over the un-acknowledged backlog.

Driver facts verified against official sources:

- **`google-cloud-pubsub` 2.44.1** is the current stable release of the
  "Google Cloud Pub/Sub client library" on PyPI (2026-12-10; Apache-2.0;
  Python >= 3.10) — https://pypi.org/project/google-cloud-pubsub/ (changelog:
  https://docs.cloud.google.com/python/docs/reference/pubsub/latest/changelog).
- `SubscriberClient.pull(subscription, max_messages)` is a unary RPC taking
  the subscription in `projects/{project}/subscriptions/{sub}` format and
  returning `PullResponse.received_messages`; each `ReceivedMessage` carries
  `ack_id`, `message`, and `delivery_attempt`. `max_messages` is an upper
  bound only, and `return_immediately=true` is "discouraged" — otherwise "the
  system may wait a bounded amount of time for at least one message"
  (https://docs.cloud.google.com/python/docs/reference/pubsub/latest/google.cloud.pubsub_v1.subscriber.client.Client;
  REST: https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/pull).
  An empty response "does not necessarily mean no messages are available"
  (https://cloud.google.com/pubsub/docs/pull).
- `SubscriberClient.acknowledge(subscription, ack_ids)` marks messages
  processed; `SubscriberClient.modify_ack_deadline(subscription, ack_ids,
  ack_deadline_seconds)` resets leases for exactly the given `ack_id`s (range
  0–600, does not change the subscription-level deadline), and "specifying
  zero might immediately make the message available for delivery to another
  subscriber client" — this is how the library implements `Message.nack()`
  (same Client reference; REST
  https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/modifyAckDeadline).
  Every message not acknowledged "will be redelivered after the ack deadline"
  (https://cloud.google.com/pubsub/docs/pull); by default an acknowledged
  message is discarded from the subscription's backlog while un-acknowledged
  messages are retained (https://cloud.google.com/pubsub/docs/subscription-message-retention).
- `PubsubMessage` fields: `data` (bytes; the message must have non-empty
  `data` or at least one attribute), `attributes` (string map, ≤100 entries),
  `message_id` — "assigned by the server when the message is published,
  guaranteed to be unique within the topic" — `publish_time` — "populated by
  the server" at publish — and `ordering_key`
  (https://cloud.google.com/pubsub/docs/reference/rest/v1/PubsubMessage).
- `SubscriberClient.get_subscription(name)` returns the subscription whose
  `topic` field is "the name of the topic from which this subscription is
  receiving messages. Format is `projects/{project}/topics/{topic}`"
  (Client/type reference: https://docs.cloud.google.com/python/docs/reference/pubsub/latest/google.cloud.pubsub_v1.subscriber.client.Client).
- Delivery is at-least-once: "in general, Pub/Sub delivers each message once
  and in the order it was published, but … messages may sometimes be
  delivered out of order or more than once" and "any message can be
  redelivered at any time, so your subscriber must be idempotent"; ordering
  is guaranteed only per non-empty `ordering_key` when the subscription has
  message ordering enabled
  (https://cloud.google.com/pubsub/docs/delivery-semantics,
  https://cloud.google.com/pubsub/docs/subscription-properties).
- Sync `pull` has no flow control and no lease management: `max_messages`
  bounds one response, and the caller owns `acknowledge` /
  `modify_ack_deadline`; the `FlowControl`/lease-extension machinery exists
  only on the streaming `subscribe()` callback path
  (https://cloud.google.com/pubsub/docs/flow-control,
  https://docs.cloud.google.com/python/docs/reference/pubsub/latest/google.cloud.pubsub_v1.subscriber.client.Client,
  official sample: https://github.com/googleapis/python-pubsub/blob/main/samples/snippets/subscriber.py).
- `projects.subscriptions.seek` to a timestamp marks everything published
  before it as acknowledged and after it as un-acknowledged — i.e. it purges
  or replays backlog and mutates subscription state
  (https://cloud.google.com/pubsub/docs/replay-overview).
- Alternatives considered: the streaming `subscribe()` path in the same
  package (background threads, callback futures, automatic lease renewal),
  and raw gRPC/REST against the Pub/Sub API (hand-rolled protocol and auth).

## Goals / Non-Goals

**Goals:**

- A `GooglePubSubConnector` with `name = "google_pubsub"` and caller-declared
  `GooglePubSubStream(spec, subscription)` bindings, behaviorally isomorphic
  to the neo4j/valkey/kafka connectors' obligations (same error wording
  shape, same zero-batch drift guarantee).
- Half-open window extraction on server-assigned `publish_time`, driven
  entirely by `ExtractWindow`, deterministic across pulls, with strictly
  read-only consumption (nothing ever acknowledged).
- Tests green with the subscriber entirely faked (no GCP project required).

**Non-Goals:**

- No publishing, no acknowledgment of any kind as processed, no subscription
  create/seek/patch/delete, no snapshots, no exactly-once delivery
  configuration.
- No subscription or schema introspection for streams or columns; no
  dead-letter, ordering-key enablement, or retry-policy management — the
  connector only reads what `pull` hands it.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.
- No streaming pull, no background threads, no async event loop — one
  synchronous `pull` loop per extract.

## Decisions

1. **Package layout follows the neo4j/valkey/kafka pattern**: a new
   `src/balt/connectors/google_pubsub/` folder with `__init__.py`
   re-exporting only `GooglePubSubConnector` and `GooglePubSubStream`,
   `connector.py`, `README.md`, `CHANGELOG.md`. **No `schemas.py`**: Pub/Sub
   topics are arbitrary — each topic carries whatever its publishers wrote,
   message `data` is untyped bytes, and the same subscription's payload shape
   may differ per publisher. That places Pub/Sub squarely in the
   neo4j/valkey/kafka "caller-declared stream bindings" camp rather than the
   postgres/buildkite "fixed house schema constants" camp: schemas arrive
   with the caller's `StreamSpec` binding and are validated by `StreamSpec`
   itself; the connector declares nothing module-level. The contract gate
   discovers `GooglePubSubConnector` structurally (folder name uses the
   house underscore convention: `google_ads`, `google_play_console`,
   `google_pubsub`).
2. **Driver: `google-cloud-pubsub` (extra
   `google-pubsub = ["google-cloud-pubsub>=2.44"]`, current stable 2.44.1).**
   It is Google's official client; the exact API this design needs is
   documented and stable: `pull`, `acknowledge`, `modify_ack_deadline`,
   `get_subscription`, `subscription_path`, `close`. The synchronous
   `pull()` path is a plain unary RPC returning plain response objects — no
   event loop, no callback threads — so it fits the house synchronous
   `Connector` protocol whose `extract()` must return a streaming iterator.
   Rejected: the streaming `subscribe()` path in the same package (its
   `FlowControl`, background thread pool, and automatic lease management are
   built around callback futures, a poor fit and a nondeterministic delivery
   source) and raw gRPC/REST (hand-rolled auth, retries, and proto decoding).
   One choice, no fallback (kafka Decision 2 precedent).
3. **Window resolution is client-side on `publish_time`.** `pull` has no
   time filter and the only cursor operation, `seek`, mutates the
   subscription's acknowledgment state (rejected outright — see Decision 8),
   so the connector filters every pulled message against the half-open
   interval `[window.start, window.end)` using the server-assigned
   `publish_time` converted to a tz-aware UTC `datetime` (rendered as Arrow
   `timestamp("us", tz="UTC")`). Bounds come only from `window` — never
   wall-clock. A message with no `publish_time` cannot be windowed or sorted
   and raises naming stream and message id with zero batches (the
   `TIMESTAMP_NOT_AVAILABLE` analog). Messages with
   `publish_time < window.start` are skipped as pre-window backlog.
4. **Termination: window frontier, with bounded empty tolerance.** The loop
   issues `pull(subscription, max_messages=_PULL_MAX_MESSAGES = 500)`
   repeatedly. A response that contains at least one message with
   `publish_time < window.end` keeps the loop going (pre-window messages
   included — the frontier has not been passed). The loop stops at the first
   response in which **every** message has `publish_time >= window.end` —
   the visible frontier has passed the window — or after
   `_MAX_CONSECUTIVE_EMPTY_PULLS = 3` consecutive empty responses (the docs
   warn that empty "does not necessarily mean no messages are available", so
   a single empty response is not trusted; each empty pull already lets the
   server "wait a bounded amount of time for at least one message", so the
   tolerance is pure I/O patience and never feeds a window bound). This
   mirrors the kafka design's accepted assumption class: Pub/Sub delivers
   "in general … in the order it was published" but guarantees it only per
   ordering key, so the frontier rule assumes approximately publish-ordered
   delivery (Risks). Unlike streaming pull, sync `pull` performs no flow
   control, so bounded `max_messages` responses plus the orchestrator-sized
   window are the only throttles — the same full-window materialization
   trade-off valkey and kafka accept.
5. **Two-phase extract: pull, release, validate, then emit.** `extract()` is
   a plain function, not a generator. Phase 1 lazily imports the driver,
   builds settings, resolves the subscription path and topic (one read-only
   `get_subscription` call), then runs the pull loop, collecting every
   message's `ack_id` and decoding rows: `data` strictly UTF-8 decoded
   (empty bytes → `NULL`, mirroring kafka's tombstone), `attributes`
   rendered as a compact JSON **object** (`{}` when absent — attributes are a
   map, so unlike kafka's header array there are no duplicate keys to
   preserve), envelope projected, and JSON payload parsed only when the spec
   declares columns beyond the envelope (non-JSON or `NULL` data then raises
   naming stream/partition-equivalent message id). A `try/finally` then
   **releases every collected `ack_id`** (Decision 8) and closes the client
   the moment consumption ends or fails. Phase 2 validates that every
   in-window row carries all declared payload columns (neo4j-style
   pre-validation), raising `ValueError` naming stream and missing column
   with **zero batches**. Phase 3 deduplicates by `message_id`, sorts rows by
   `(publish_time, message_id)`, and returns an iterator of
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. Because nothing is yielded before phases 1–2
   finish, the client is closed and all messages released on every path —
   success, validation failure, or client error — before any batch exists,
   even if the caller never iterates the result. Config/import errors raise
   eagerly when `extract()` is called; unknown stream names list the declared
   streams.
6. **Envelope and projection rules.** Envelope: `topic` from the
   subscription's `topic` field (one `get_subscription` read per extract —
   `pull` responses do not carry the topic, and the binding only knows the
   subscription; the field is the full `projects/{p}/topics/{t}` path and a
   deleted topic raises an actionable error), `message_id`, `publish_time`,
   `ordering_key` (nullable — dropping it would silently lose ordering
   metadata), `attributes` as compact JSON, `data` as UTF-8 string or
   `NULL`. Payload: only when the spec declares columns beyond the envelope
   is `data` parsed as JSON — decode or parse failure raises naming stream
   and message id. Extra JSON keys are ignored, never widen the schema;
   missing declared columns raise in phase 2. Non-UTF-8 binary payloads are
   out of scope for the envelope's string column, exactly as kafka's `value`.
7. **Deterministic order and at-least-once dedupe.** Pull responses arrive
   in unspecified order and any message may be redelivered (a long extract
   can outlive an ack deadline, and Pub/Sub may redeliver "at any time"), so
   rows are deduplicated by `message_id` — server-assigned and "guaranteed to
   be unique within the topic", and a stream binds exactly one subscription,
   hence exactly one topic — then sorted by `(publish_time, message_id)`: a
   total order over unique messages derived from the source itself. An
   unchanged backlog therefore yields byte-identical batches on rerun (the
   idempotency contract; reconciliation on change happens downstream via
   `overwrite_partition`).
8. **Read-only posture: never acknowledge, release everything.** The
   connector never calls `acknowledge` anywhere — an ack would mark messages
   processed subscription-wide, permanently removing them from the shared
   backlog (default behavior discards acknowledged messages) and would also
   make the next rerun see an empty window, destroying idempotency. Instead
   `pull` inherently takes in-flight leases (pulled messages are invisible to
   further delivery until their ack deadline expires), so phase 1's
   `finally` issues one `modify_ack_deadline(subscription, ack_ids,
   ack_deadline_seconds=0)` — the documented nack/release — restoring every
   message to immediately-eligible delivery. This is read-only with respect
   to consumption *progress* (nothing is ever marked processed) and is the
   narrowest way to leave the backlog exactly as found: release before any
   batch is emitted; release on failure too (a crash before release only
   delays redelivery until the ack deadline — un-acked messages always
   redeliver, so nothing is ever lost). Tests assert zero `acknowledge` calls
   and that every pulled `ack_id` is released, on success and on failure.
   Rejected alternatives: ack-after-read (violates read-only and breaks
   reruns), no release at all (a rerun within the ack deadline would see a
   different backlog → non-identical batches), and seek-to-start (mutates
   acknowledgment state and purges backlog for every other consumer).
   Mid-loop redelivery of an already-collected message yields a fresh
   `ack_id`, so all distinct `ack_id`s seen are collected for release.
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.google_pubsub`
   and any other connector package (postgres/redshift and valkey/redis
   precedent). The protocol is structural (`name`, `streams()`,
   `extract()`), so duplication over coupling is the house choice; window
   semantics (`ExtractWindow`, half-open, bounds from the window only) come
   from `src/balt/contracts.py` unchanged.
10. **Config: `GooglePubSubSettings` (`pydantic-settings`) + constructor
    override.** The prefix is `BALT_GOOGLE_PUBSUB_` — it spells the
    connector's own name with underscores, matching the house convention of
    the other multi-word Google connectors (`BALT_GOOGLE_ADS_*`,
    `BALT_GOOGLE_PLAY_*`, `BALT_GOOGLE_SEARCH_CONSOLE_*`); the terser
    `BALT_GCPUBSUB_*` was rejected as the only abbreviated prefix in the
    tree. The one variable, `BALT_GOOGLE_PUBSUB_PROJECT_ID`, resolves bare
    subscription names (`name` → `projects/{project}/subscriptions/{name}`
    via `subscription_path`); a full resource path in the binding needs no
    project, and a bare name with neither constructor `project_id` nor the
    variable set raises a config error **naming
    `BALT_GOOGLE_PUBSUB_PROJECT_ID`** (raised when `extract()` runs, like
    kafka). Credentials are deliberately NOT re-plumbed: the SDK's standard
    chain (`GOOGLE_APPLICATION_CREDENTIALS`, ADC, attached service
    accounts) and `PUBSUB_EMULATOR_HOST` are honored natively — no balt
    credential variables, no secrets in code. Connection and API failures
    (including topic lookup) translate to chained
    `ConnectionError("google-pubsub … failed: …")` preserving the original;
    a release failure while extraction would otherwise succeed raises the
    same chained `ConnectionError`, while an in-flight extraction error is
    never masked by it. The missing extra raises `ImportError` naming
    `balt-etl[google-pubsub]` (ADR 0003). The extra is declared in
    `[project.optional-dependencies]`, `all`, and `dev`.
11. **Tests fake the subscriber at one seam.** `tests/test_google_pubsub_connector.py`
    monkeypatches a module-level subscriber factory with an in-memory fake
    implementing `pull` (canned responses, including empties),
    `get_subscription`, `modify_ack_deadline`, `acknowledge` (recorded, must
    stay untouched), and `close`, recording every method called. The five
    mandated cases run through `assert_connector_contract`; extras cover
    frontier and bounded-empty termination, half-open boundary messages,
    pre-window skip, historical windows independent of current time,
    missing-`publish_time` raising with zero batches, deterministic
    `(publish_time, message_id)` ordering under interleaved/redelivered
    pulls, dedupe of a redelivered message, envelope and JSON payload
    projection, drift (added key unchanged; missing declared column raises
    with zero batches), config precedence and env-var naming, missing-extra
    wording, close/release-on-every-path with no `acknowledge` call ever,
    and batching at `_BATCH_ROWS = 2`. The contract gate registers a
    `_google_pubsub_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and the deterministic sort — the same trade-off the
  valkey and kafka connectors accept, bounded by the orchestrator's window
  slicing.
- **The frontier rule assumes approximately publish-ordered delivery**,
  which Pub/Sub states as general behavior but guarantees only per ordering
  key; an out-of-order in-window message delivered after the frontier could
  be missed. Accepted, exactly as kafka accepts per-partition timestamp
  ordering: the alternative (draining until empty) never terminates on a
  busy subscription, and every real alternative (`seek`) mutates shared
  subscription state. Reruns re-scan the same released backlog under the
  same rule.
- **A transient empty response ends extraction early** (the docs warn empty
  ≠ end-of-stream); the 3-consecutive-empty tolerance bounds the common case.
  Safe to accept: nothing is ever acknowledged, so a rerun sees the same
  backlog — worse case is an under-filled run, never data loss.
- **Release is best-effort like any ack-side RPC**: a rerun racing the
  redelivery propagation of a just-released batch could briefly see fewer
  messages (Pub/Sub delivery is eventually consistent around state
  changes); a crash mid-extract skips release entirely and messages
  reappear only after the ack deadline. Both are un-acked → redelivered,
  never lost.
- **Pre-window backlog is scanned and skipped on every run**: without a
  read-only seek, messages older than `window.start` that remain
  un-acknowledged are pulled again each extract (retention discards
  un-acknowledged messages after its default window, bounding the cost).
  Operators extracting from dedicated subscriptions should keep windows
  recent; shared subscriptions make rerun determinism depend on other
  consumers not acking the backlog mid-extract — both documented in the
  README.
- **`get_subscription` adds one RPC and one IAM permission**
  (`subscriptions.get` alongside pull and modify-ack-deadline rights) to
  learn the envelope's `topic`, since `pull` responses never carry it;
  cheaper than requiring callers to duplicate the topic in the binding and
  immune to binding drift.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `google-pubsub` extra to `pyproject.toml`,
and archives the change.
