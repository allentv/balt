# connectors/aws-sqs Delta Spec

## Purpose

Extract fixed-schema, window-bounded message streams from Amazon SQS
standard and FIFO queues so balt pipelines can load queue messages into
Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors — with a
guarantee that receiving never deletes.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and emit only messages whose broker-assigned `SentTimestamp` system
attribute (epoch milliseconds converted to tz-aware UTC) falls in the
half-open interval `[start, end)`. Extraction SHALL keep receiving until an
empty receive so no in-window message is missed regardless of arrival order,
and the connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against messages sent at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 messages are emitted

#### Scenario: Out-of-order arrival does not truncate the window

- **WHEN** a message with an in-window `SentTimestamp` is received after a message with a timestamp at or after `window.end`
- **THEN** the in-window message is still emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the messages inside that historical window

### Requirement: Emission order is deterministic and each message is emitted once

The connector SHALL deduplicate received messages by `message_id`. For
standard queues it SHALL emit rows ordered by ascending `sent_timestamp`
with `message_id` as the tie-breaker; for FIFO queues it SHALL preserve the
receive order the FIFO service guarantees. An unchanged queue in an
unchanged state therefore yields the same sequence of records.

#### Scenario: Standard-queue receives are reordered deterministically

- **WHEN** receives from a standard queue return messages in arbitrary order
- **THEN** emitted records are ordered by `sent_timestamp`, then `message_id`

#### Scenario: FIFO receive order is preserved

- **WHEN** extracting from a FIFO queue
- **THEN** emitted records follow the order in which the FIFO service returned them

#### Scenario: A redelivered message is emitted once

- **WHEN** the same `message_id` is received twice during one extraction
- **THEN** it contributes exactly one emitted row

### Requirement: Every record carries the fixed envelope

Every emitted record SHALL carry exactly the fixed envelope columns: `queue`
(string), `message_id` (string), `sent_timestamp` (tz-aware UTC),
`attributes` (string, compact JSON of the message system attributes),
`message_attributes` (string, compact JSON of the sender's attributes), and
`body` (string, nullable). A received message without a `SentTimestamp`
SHALL raise an error naming the stream and the message id before any batch
is emitted.

#### Scenario: Envelope columns are populated from the message

- **WHEN** a message is emitted
- **THEN** its envelope carries the queue URL, message id, sent timestamp, system attributes, message attributes, and body

#### Scenario: Message without a sent timestamp raises

- **WHEN** a received message carries no `SentTimestamp` system attribute
- **THEN** extraction raises naming the stream and the message id with zero batches emitted

### Requirement: Streams are caller-declared bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec` and a queue
URL; the connector MUST NOT introspect queues to discover streams or
columns. Envelope columns SHALL be populated from the message itself, and
any other declared column SHALL be projected from the message body parsed
as a JSON object. An extract with a stream name that was not declared SHALL
raise an error listing the declared stream names.

#### Scenario: No queue introspection

- **WHEN** the connector is constructed with stream bindings for two queues
- **THEN** `streams()` returns exactly those declared specs without contacting SQS

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Payload columns come from the JSON body

- **WHEN** a stream declares payload columns beyond the envelope and a message body is a JSON object containing them
- **THEN** those columns are projected from the parsed body alongside the envelope

### Requirement: Schema drift cannot widen or silently null-fill output

Source fields that are not declared MUST NOT appear in the output: extra
JSON keys in a message body SHALL never widen the emitted schema. A declared
payload column absent from any in-window message SHALL raise an error naming
the stream and the column with zero batches emitted, as SHALL a non-JSON
body when payload columns are declared. The connector MUST NOT null-fill
missing declared columns.

#### Scenario: Added source field leaves the stream unchanged

- **WHEN** message bodies in the window carry JSON keys not present in the declared schema
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared payload column missing raises with zero batches

- **WHEN** an in-window message body lacks a declared payload column
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Non-JSON body with declared payload columns raises

- **WHEN** payload columns are declared and an in-window message body is not a JSON object
- **THEN** extraction raises an actionable error with zero batches emitted

### Requirement: Configuration comes from arguments, environment, or the AWS SDK chain

The region SHALL come from a constructor `region` argument, the
`BALT_AWS_SQS_REGION` environment variable, or the AWS SDK's standard region
resolution, in that precedence order; credentials SHALL come from the AWS
SDK's standard credential chain, and the connector MUST NOT define its own
credential variables or hardcode credentials. A region that cannot be
resolved SHALL raise an error naming `BALT_AWS_SQS_REGION`.

#### Scenario: Region provided via environment

- **WHEN** the connector is constructed without `region` and `BALT_AWS_SQS_REGION` is set
- **THEN** extraction uses that region

#### Scenario: Constructor overrides environment

- **WHEN** `region` is passed to the constructor while `BALT_AWS_SQS_REGION` is also set
- **THEN** the constructor value is used

#### Scenario: No region resolvable anywhere

- **WHEN** no region is set in arguments, environment, or SDK configuration
- **THEN** extraction raises an error naming `BALT_AWS_SQS_REGION`

#### Scenario: Missing credentials preserve the SDK error

- **WHEN** the AWS SDK's credential chain cannot resolve credentials
- **THEN** extraction raises an error that includes the SDK's original credential failure

### Requirement: Extraction never deletes or mutates the queue

Extraction SHALL be strictly read-only with respect to queue contents: the
connector MUST NOT call `DeleteMessage` (SQS removes a message only when a
consumer deletes it), MUST NOT change queue attributes, and MUST NOT create
or delete queues. Every received message SHALL be returned to full
visibility with `ChangeMessageVisibility(..., 0)` before extraction
returns, on every path.

#### Scenario: No message is ever deleted

- **WHEN** an extraction runs to completion or fails partway
- **THEN** no `DeleteMessage` call is issued for any message

#### Scenario: Received messages are visible again after a successful extract

- **WHEN** an extraction completes successfully
- **THEN** every message received during it is still in the queue with its visibility restored

#### Scenario: Received messages are visible again after a failed extract

- **WHEN** an extraction fails after messages have been received
- **THEN** visibility is restored for every received message and no message is lost

#### Scenario: Queue configuration is untouched

- **WHEN** extraction runs against a queue
- **THEN** the connector issues no queue creation, deletion, or attribute change

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no messages — including an empty queue — extraction
SHALL complete successfully and yield zero record batches whose schema
equals `StreamSpec.schema`.

#### Scenario: Empty queue

- **WHEN** extracting from a queue with no messages
- **THEN** the first receive reports empty and the extract yields zero batches with the declared schema

#### Scenario: All messages pre-window

- **WHEN** every received message has a `SentTimestamp` before `window.start`
- **THEN** the extract yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged queue SHALL
produce identical batches in the same order, because `SentTimestamp` is a
stable broker-assigned attribute, received messages are released before the
extract returns, and ordering is derived from message metadata rather than
receive timing.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged queue
- **THEN** both runs emit the same batches in the same order

### Requirement: SDK failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[aws-sqs]`. SQS API failures during extraction SHALL raise
an error that preserves the original failure for diagnosis. A failure to
restore visibility when extraction would otherwise succeed SHALL raise an
error that includes the original failure, and SHALL NOT mask an error that
is already in flight.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `aws-sqs` extra installed
- **THEN** the raised error names `balt-etl[aws-sqs]`

#### Scenario: API failure

- **WHEN** SQS returns an error for a receive or visibility call
- **THEN** extraction raises an error that includes the original API failure

#### Scenario: Release failure does not mask an extraction error

- **WHEN** visibility restoration fails while an extraction error is already in flight
- **THEN** the original extraction error is what surfaces
