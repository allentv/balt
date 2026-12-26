# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `kafka`
exemplar establishes the shape for queue/log sources — caller-declared
bindings, fixed envelope plus JSON payload projection, half-open window,
deterministic order — and the in-flight `google-pubsub` change is the
closest read-only queue analog: client-side windowing, release-everything
in `finally`, never mark processed. SQS differs from Pub/Sub in one decisive
way: it has no cursor operation at all — receive is the only read, visibility
is per-message and time-boxed, and deletion happens only via an explicit
`DeleteMessage` call the connector simply never makes.

Driver/API facts verified against official sources:

- **`boto3` 1.44.x** is the current stable AWS SDK for Python release line
  (boto3 docs pinned at 1.44.6, botocore paginator docs at 1.45.5) —
  https://pypi.org/project/boto3/ ; SQS client reference:
  https://docs.aws.amazon.com/boto3/latest/reference/services/sqs.html.
- `ReceiveMessage` "retrieves one or more messages (up to 10)" and is
  read-only: messages leave a queue only through `DeleteMessage`,
  expiration, or the queue's retention policy. Request parameters include
  `WaitTimeSeconds` (0–20, long polling), `MaxNumberOfMessages` (1–10),
  `VisibilityTimeout` (per-request override, seconds), and
  `MessageSystemAttributeNames` — the documented replacement for the
  deprecated `AttributeNames`
  (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html).
- Short polling "can return empty responses even when a queue contains
  messages"; long polling (`WaitTimeSeconds > 0`) avoids those false
  empties (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/short-and-long-polling.html).
- Message system attributes: `SentTimestamp` — "the time the message was
  sent to the queue", epoch milliseconds; `ApproximateFirstReceiveTimestamp`
  — the time the message was *first received*, i.e. a function of consumer
  activity, not of the message itself
  (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_Message.html,
  https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-metadata.html).
- `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout=0)` makes a
  received message immediately visible again; a receipt handle becomes
  invalid once its visibility timeout elapses
  (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html).
  The visibility timeout can be set per `ReceiveMessage` call without
  touching queue configuration (ReceiveMessage reference, above).
- Standard queues give no ordering guarantee ("messages are delivered in no
  particular order" / best-effort); FIFO queues preserve order per message
  group and deduplicate on `MessageDeduplicationId`
  (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html,
  https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues.html).
- boto3 credentials resolve through the standard chain (environment,
  shared config/SSO, container/instance providers, assume-role) —
  https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html.
- Alternatives considered: hand-rolled SigV4 over stdlib `urllib`
  (https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigvig.html),
  `botocore` used directly, `aioboto3`.

## Goals / Non-Goals

**Goals:**

- An `AWSSqsConnector` with `name = "aws_sqs"` and caller-declared
  `AWSSqsStream(spec, queue_url)` bindings, behaviorally isomorphic to the
  neo4j/valkey/kafka/google_pubsub connectors' obligations (same error
  wording shape, same zero-batch drift guarantee).
- Half-open window extraction on `SentTimestamp`, driven entirely by
  `ExtractWindow`, deterministic across runs for both standard and FIFO
  queues, with an explicit no-delete guarantee and visibility restored for
  every received message on every path.
- Tests green with the SQS client entirely faked (no AWS account
  required).

**Non-Goals:**

- No `DeleteMessage`, no queue create/delete, no `SetQueueAttributes` —
  the queue's configuration and contents are never mutated.
- No queue or schema introspection; no dead-letter, redrive-policy, or
  server-side-encryption management; no FIFO message-group fan-in
  decisions.
- No SQS Extended Queue (S3 payload offload), no message-attribute-based
  filtering (`MessageFilterAttributeNames`) — filtering is the connector's
  own half-open window test, applied uniformly.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.
- No async receive loops — one synchronous receive loop per extract.

## Decisions

1. **Package layout follows the neo4j/valkey/kafka pattern**: a new
   `src/balt/connectors/aws_sqs/` folder with `__init__.py` re-exporting
   only `AWSSqsConnector` and `AWSSqsStream`, `connector.py`, `README.md`,
   `CHANGELOG.md`. **No `schemas.py`**: SQS payloads are arbitrary bytes —
   each queue carries whatever its producers sent, and the same queue's
   shape may differ per producer, so this is the neo4j/valkey/kafka
   "caller-declared stream bindings" camp: schemas arrive with the
   caller's `StreamSpec` binding and are validated by `StreamSpec` itself.
   The folder uses the house underscore convention (`google_ads`,
   `google_play_console` → `aws_sqs`); the capability path stays
   hyphenated (`connectors/aws-sqs`), matching the change id.
2. **Driver: `boto3` behind the `aws-sqs` extra (`boto3>=1.44`) — the
   stdlib-SigV4 alternative was considered and rejected.** SQS's signed
   request requires a canonical request, hex HMAC-SHA256 chain, and
   session-token handling; hand-rolling that in stdlib is security-critical
   crypto code that must track the signing spec
   (https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigvig.html),
   and it still would not provide what boto3 gives for free: the standard
   credential chain (env, shared config, SSO, ECS/IMDS, assume-role —
   https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html),
   retry/timeout behavior, and region resolution. ADR 0003 explicitly
   allows a source-connector SDK as an optional extra, imported lazily
   inside a function with missing-extra errors naming `balt-etl[aws-sqs]`.
   Rejected: **stdlib `urllib` + hand-rolled SigV4** (crypto risk, no
   credential chain, no retries); **`botocore` directly** (lower-level
   session/client surface with no benefit over boto3 for one service);
   **`aioboto3`** (asyncio, poor fit for the synchronous `extract()`);
   lightweight third-party SQS wrappers (small maintenance surface, but
   they wrap boto3 anyway and add a dependency). One choice, no fallback
   (kafka Decision 2 precedent). The same reasoning is recorded for the
   sibling `aws-glue` change, which lands its own `aws-glue` extra.
3. **Window resolution is client-side on `SentTimestamp`.** The connector
   requests `MessageSystemAttributeNames=["All"]` (the documented
   replacement for the deprecated `AttributeNames`) and filters every
   received message against the half-open interval `[window.start,
   window.end)` using `SentTimestamp` (epoch ms → tz-aware UTC `datetime`,
   rendered as Arrow `timestamp("us", tz="UTC")`). `SentTimestamp` is the
   stable send-time of the message; `ApproximateFirstReceiveTimestamp` was
   rejected because it records *receive* time — a function of consumer
   activity and visibility expiry, absent until some consumer first
   receives the message, and semantically not the event the window should
   bound. Bounds come only from `window` — never wall-clock. A message with
   no `SentTimestamp` raises naming stream and message id with zero batches
   (the `TIMESTAMP_NOT_AVAILABLE` analog). SQS has no server-side time
   filter and no seek, so filtering is client-side for every message
   received.
4. **Termination: drain the visible backlog to an empty receive — no
   frontier.** The loop issues `receive_message` with
   `MaxNumberOfMessages=10` and `WaitTimeSeconds=10` (long polling, so an
   empty response genuinely means no ready messages rather than a
   short-poll false empty) and stops at the first empty response. A
   frontier rule (stop at the first message with `SentTimestamp >= end`,
   as kafka and google_pubsub use) is **rejected**: standard queues
   deliver with no ordering guarantee at all, and FIFO guarantees order
   only per message group, so one out-of-window message proves nothing
   about later messages — a frontier would silently drop in-window rows.
   Correctness wins: the loop drains the ready backlog and filters
   client-side; pre-window rows are skipped and out-of-window rows dropped.
   The trade-off (API cost scales with backlog, not window) is recorded in
   Risks.
5. **No-delete guarantee and release-on-every-path.** The connector never
   calls `DeleteMessage` — verified: SQS removes a message only on an
   explicit delete, so a receive alone leaves it in the queue (ReceiveMessage
   reference). Received messages *are* made invisible for the queue's
   visibility timeout, so: (a) each receive passes a per-request
   `VisibilityTimeout` of `_RECEIPT_VISIBILITY_SECONDS = 900` (a
   request parameter, not a queue-attribute mutation) chosen to outlast
   typical extracts, keeping receipt handles valid; (b) every receipt
   handle is collected and a `finally` issues
   `change_message_visibility(ReceiptHandle=h, VisibilityTimeout=0)` for
   each — the documented "make it immediately visible again" — restoring
   the backlog before any batch exists, on success and on failure alike.
   A release failure while extraction would otherwise succeed raises a
   chained `ConnectionError("aws-sqs release failed: …")`; an in-flight
   extraction error is never masked by it. Even a total release failure
   (or process crash) loses nothing: expired visibility automatically
   returns messages. Rejected: relying on visibility expiry alone (a
   rerun within the timeout would see a different backlog →
   non-identical batches); deleting after read (violates read-only and
   destroys the queue for everyone).
6. **Two-phase extract: receive, release, validate, then emit.**
   `extract()` is a plain function, not a generator: phase 1 lazily imports
   the driver, builds settings, resolves the region, and runs the receive
   loop collecting rows and receipt handles (decoding bodies, rendering
   attributes, projecting the envelope). A `finally` then restores
   visibility for every collected handle the moment the loop ends or
   fails. Phase 2 validates that every in-window row carries all declared
   payload columns (neo4j-style pre-validation), raising `ValueError`
   naming stream and missing column with **zero batches**; a non-JSON or
   binary (`NULL`) body when payload columns are declared raises in phase 1
   with the same zero-batch guarantee. Phase 3 deduplicates by
   `message_id`, orders rows per Decision 7, and returns an iterator of
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. Because nothing is yielded before phases 1–2
   finish, visibility is restored on every path before any batch exists,
   even if the caller never iterates the result. Config/import errors
   raise eagerly when `extract()` is called; unknown stream names list the
   declared streams.
7. **Envelope, projection, and ordering.** Envelope: `queue` from the
   binding's queue URL; `message_id`; `sent_timestamp`; `attributes` as a
   compact JSON **object** of the returned system attributes (`{}` when
   none — keys are unique in a map, so an object preserves everything
   including `ApproximateFirstReceiveTimestamp`, `SequenceNumber`,
   `MessageGroupId` for downstream use without widening the schema);
   `message_attributes` likewise as a compact JSON object (custom sender
   attributes are typed `{name: {type, value}}` maps); `body` as UTF-8 —
   empty body → empty string, non-UTF-8 binary → `NULL` (mirroring kafka's
   nullable `value`; SQS allows binary bodies, and NULL keeps
   envelope-only extracts from crashing). Payload: JSON parsed only when
   the spec declares columns beyond the envelope — `NULL`/non-JSON body
   then raises naming stream and message id. Extra JSON keys never widen;
   missing declared columns raise in phase 2. Ordering: **standard
   queues** sort by `(sent_timestamp, message_id)` — a total order derived
   from source metadata, because receive order is explicitly best-effort;
   **FIFO queues** keep receive order — the service guarantees per-group
   send order and sorting by timestamp (ms granularity) could reorder
   same-millisecond messages within a group, breaking the queue's own
   guarantee. Dedupe by `message_id` (server-assigned, unique per queue)
   makes at-least-once redelivery — possible if an extract outlives the
   900-second receipt visibility — contribute one row. Combined, an
   unchanged queue in an unchanged state yields byte-identical batches on
   rerun (the idempotency contract; reconciliation on change happens
   downstream via `overwrite_partition`).
8. **Config: `AWSSqsSettings` (`pydantic-settings`) + constructor
   override, credentials left to the SDK chain.** The prefix is
   `BALT_AWS_SQS_` (house multi-word convention). The only balt variable is
   `BALT_AWS_SQS_REGION`: `region` constructor argument →
   `BALT_AWS_SQS_REGION` → boto3's standard region resolution; a region
   that cannot be resolved anywhere raises a config error **naming
   `BALT_AWS_SQS_REGION`** (the balt-provided way to fix it), raised when
   `extract()` runs, like kafka. Credentials are deliberately NOT
   re-plumbed: the SDK's standard chain (env keys, `~/.aws` profiles/SSO,
   container/instance providers, assume-role) is the idiomatic AWS surface
   and covers far more than `BALT_*` variables could — no balt credential
   variables, no secrets in code (google_pubsub Decision 10 precedent).
   API failures translate to chained
   `ConnectionError("aws-sqs … failed: …")` preserving the original
   `ClientError`; the missing extra raises `ImportError` naming
   `balt-etl[aws-sqs]` (ADR 0003). The extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev`.
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.aws_sqs` and
   any other connector package — including `aws_glue`, which lands its own
   extra and settings class in a sibling change (postgres/redshift and
   valkey/redis precedent). The protocol is structural; window semantics
   come from `src/balt/contracts.py` unchanged.
10. **Tests fake the client at one seam.** `tests/test_aws_sqs_connector.py`
    monkeypatches a module-level client factory with an in-memory fake
    whose `receive_message` serves canned batches (including an empty
    response), with `change_message_visibility` and `delete_message`
    recorded — `delete_message` must stay untouched. The five mandated
    cases run through `assert_connector_contract`; extras cover
    drain-to-empty termination, half-open boundary messages, pre-window
    skip, historical windows independent of current time, missing
    `SentTimestamp` raising with zero batches, standard-queue sort vs FIFO
    receive order, `message_id` dedupe of a redelivered row, envelope and
    JSON payload projection (binary body → `NULL` → payload error), drift
    (added key unchanged; missing declared column raises with zero
    batches), config precedence and env-var naming, missing-extra wording,
    release-on-every-path with zero `delete_message` calls, the
    release-failure translation (and its non-masking rule), and batching at
    `_BATCH_ROWS = 2`. The contract gate registers an
    `_aws_sqs_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **Drain-to-empty cost scales with the visible backlog, not with the
  window**: on a queue with a large backlog every extract reads everything
  ready, because no sound frontier exists (Decision 4). Accepted —
  correctness over fetch cost; callers control backlog size via queue
  retention/DLQ policy, and the orchestrator's window slicing still bounds
  validation and memory.
- **An extract longer than the 900-second receipt visibility** lets SQS
  return still-uncollected messages to other consumers mid-run, and can
  expire receipt handles before release. Both are safe: dedupe by
  `message_id` keeps a single run consistent, expired handles mean the
  message is already visible (release failure is translated, not hidden),
  and nothing is ever deleted.
- **A crash mid-extract skips release entirely**; messages reappear when
  their visibility elapses — inherent to visibility-based leases, strictly
  safer than ack-based systems where a crash before ack loses nothing but
  a crash after ack removes data. Worst case here is a delayed rerun, not
  data loss.
- **Rerun determinism assumes the queue is unchanged between runs**: if
  another consumer deletes in-window messages between two runs, the rerun
  legitimately sees a different backlog — the standard source-changed case
  shared by every connector.
- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and deterministic ordering — the same trade-off
  valkey, kafka, and google_pubsub accept.
- **No live AWS integration test**: same seam as every other connector —
  the contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `aws-sqs` extra to `pyproject.toml`, and
archives the change. Recorded follow-up (not in this change): a
`MessageFilterAttributeNames` fast path so producers tag in-window traffic
and large backlogs can be filtered server-side when the deployment allows.
