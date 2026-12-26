# Proposal

## Why

Amazon SQS is the default queue in most AWS estates, and teams want its
message backlog captured into the lakehouse for audit, replay, and analytics
— but balt has no SQS source, and naive drains delete messages out from under
live consumers. This change adds a connector that extracts window-bounded
message streams from SQS queues with an explicit guarantee: a receive never
deletes, and every received message is returned to visibility.

## What Changes

- Add an `aws_sqs` source connector that extracts window-bounded message
  streams from standard and FIFO queues: messages are received with
  long polling, filtered client-side against the half-open interval
  `[start, end)` derived solely from `ExtractWindow` (never wall clock) on
  the broker-assigned `SentTimestamp` system attribute, then the visible
  backlog is drained until an empty receive, so reruns of an unchanged queue
  are identical.
- Caller-declared bindings mirroring the kafka/neo4j constructor shape:
  `AWSSqsConnector(*, streams: tuple[AWSSqsStream, ...])` and
  `AWSSqsStream(spec, queue_url)` — queue payloads are arbitrary, so there is
  no `schemas.py` and no queue introspection.
- Fixed envelope columns available to every stream spec — `queue` (string),
  `message_id` (string), `sent_timestamp` (the broker `SentTimestamp` as
  tz-aware UTC), `attributes` (string, compact JSON of the message system
  attributes), `message_attributes` (string, compact JSON of the sender's
  message attributes), and `body` (string, nullable) — with any other
  declared column projected from the body parsed as JSON: extra JSON keys
  never widen the schema, a declared payload column absent from an in-window
  message raises naming the stream/column with zero batches, and non-JSON
  bodies raise an actionable error when payload columns are declared.
- Strictly read-only queue access: the connector never calls
  `DeleteMessage` (SQS deletes only when a consumer deletes), requests each
  batch with a generous per-receive `VisibilityTimeout`, and restores every
  received message with `ChangeMessageVisibility(..., 0)` in a `finally` —
  on success and on failure. No queue is created and no queue attribute is
  modified.
- Deterministic emission: standard-queue rows are sorted by
  `(sent_timestamp, message_id)`; FIFO rows keep the receive order the FIFO
  service guarantees; rows are deduplicated by `message_id` so at-least-once
  redelivery cannot duplicate output.
- Configuration through `BALT_AWS_SQS_REGION` (optional; otherwise the AWS
  SDK's standard region/credential chain) with a constructor `region`
  override; credentials come exclusively from the AWS SDK chain — no balt
  credential variables.
- The `boto3` SDK behind a lazy optional extra (`aws-sqs =
  ["boto3>=1.44"]`, added to `all` and `dev` in `pyproject.toml`), with
  missing-extra errors naming `balt-etl[aws-sqs]`; a hand-rolled stdlib
  SigV4 signer was considered and rejected (recorded in design.md).
- `tests/test_aws_sqs_connector.py` covering the five mandated cases plus
  the no-delete/no-visibility-mutation assertions, release-on-every-path,
  FIFO ordering, standard-queue sorting, and JSON payload projection against
  a faked client, plus an `_aws_sqs_contract_case` factory registered in
  `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/aws-sqs` — window-bounded, non-destructive extraction from SQS
  queues: window semantics (half-open on `SentTimestamp`, drain-to-empty),
  the fixed envelope and JSON payload projection rules, configuration,
  zero-row windows, deterministic reruns (sort/dedupe), the never-delete and
  release guarantees, FIFO ordering, SDK failure translation, and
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
  the optional `aws-sqs` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/aws_sqs/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`; no
  `schemas.py` — bindings are caller-declared),
  `tests/test_aws_sqs_connector.py`, an `_aws_sqs_contract_case` factory in
  `tests/test_connector_contract_gate.py`, and the `aws-sqs` extra in
  `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `boto3` enters only as the optional `aws-sqs` extra.
