# connectors/rabbitmq Delta Spec

## Purpose

Extract fixed-schema, window-bounded message streams from RabbitMQ queues so
balt pipelines can load broker messages into Iceberg, Delta, or flat files
under the same projection, window, idempotency, and failure obligations as
the other connectors — without ever consuming the messages they read.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and emit only messages whose AMQP `timestamp` property (epoch
seconds converted to tz-aware UTC) falls in the half-open interval
`[start, end)`. Pre-window messages SHALL be skipped, fetching SHALL stop at
the first message at or after `window.end`, and the connector MUST NOT read
wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against messages timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 messages are emitted

#### Scenario: Fetching stops at the window frontier

- **WHEN** a fetched message carries a timestamp at or after `window.end`
- **THEN** fetching stops and that message is not emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the messages inside that historical window

### Requirement: Emission order follows the queue

The connector SHALL emit messages in queue delivery order — the FIFO order
in which the broker returned them — so an unchanged queue always yields the
same sequence of records.

#### Scenario: Queue order is preserved

- **WHEN** messages are fetched from a queue in FIFO delivery order
- **THEN** emitted records follow that same order

### Requirement: Every record carries the fixed envelope

Every emitted record SHALL carry exactly the fixed envelope columns: `queue`
(string), `exchange` (string), `routing_key` (string), `message_id` (string,
nullable), `timestamp` (the AMQP `timestamp` property as tz-aware UTC),
`content_type` (string, nullable), `headers` (string, compact JSON), and
`body` (string, nullable). A fetched message with no AMQP `timestamp`
property SHALL raise an error naming the stream and the message id before
any batch is emitted.

#### Scenario: Envelope columns are populated from the message

- **WHEN** a message is emitted
- **THEN** its envelope carries the queue, exchange, routing key, message id, AMQP timestamp, content type, headers, and body

#### Scenario: Message without a timestamp raises

- **WHEN** a fetched in-window-candidate message has no AMQP `timestamp` property
- **THEN** extraction raises naming the stream and the message id with zero batches emitted

### Requirement: Streams are caller-declared bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec` and a queue
name; the connector MUST NOT introspect queues to discover streams or
columns. Envelope columns SHALL be populated from the message itself, and
any other declared column SHALL be projected from the message `body` parsed
as a JSON object. An extract with a stream name that was not declared SHALL
raise an error listing the declared stream names.

#### Scenario: No queue introspection

- **WHEN** the connector is constructed with stream bindings for two queues
- **THEN** `streams()` returns exactly those declared specs without contacting the broker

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

### Requirement: Configuration comes from arguments or environment

The broker URL SHALL come from a constructor `url` argument or the
`BALT_RABBITMQ_URL` environment variable, defaulting to
`amqp://localhost:5672/%2F` when neither is provided. Configuration errors
SHALL name the offending environment variable. The connector MUST NOT
hardcode credentials.

#### Scenario: URL provided via environment

- **WHEN** the connector is constructed without `url` and `BALT_RABBITMQ_URL` is set
- **THEN** extraction connects using the URL named by that variable

#### Scenario: Constructor overrides environment

- **WHEN** `url` is passed to the constructor while `BALT_RABBITMQ_URL` is also set
- **THEN** the constructor value is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** a configuration value rejected while parsing the URL prevents the connection from being created
- **THEN** the raised error names `BALT_RABBITMQ_URL`

### Requirement: Extraction is strictly non-destructive

Extraction SHALL be strictly non-destructive: every fetch SHALL use manual
acknowledgement (`auto_ack=False`), the connector MUST NOT call
`basic.ack` or `basic.nack`, MUST NOT publish, and MUST NOT declare,
delete, or modify any queue or exchange. Fetched messages are returned to
the queue automatically when the connection closes, so after any extraction —
successful or failed — every message fetched during it is back in the queue
and eligible for other consumers.

#### Scenario: No acknowledgment is ever issued

- **WHEN** an extraction runs to completion or fails partway
- **THEN** no `basic.ack` or `basic.nack` call is issued for any message

#### Scenario: Messages remain in the queue after a successful extract

- **WHEN** an extraction completes successfully
- **THEN** every message fetched during the extract is back in the queue

#### Scenario: Messages remain in the queue after a failed extract

- **WHEN** an extraction fails after messages have been fetched
- **THEN** the connection is closed, those messages are requeued, and no message is lost

#### Scenario: No broker state is created or changed

- **WHEN** extraction runs against a broker
- **THEN** the connector issues no queue or exchange declaration, deletion, or modification

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no messages — including an empty queue — extraction
SHALL complete successfully and yield zero record batches whose schema
equals `StreamSpec.schema`.

#### Scenario: Empty queue

- **WHEN** extracting from a queue with no messages
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: All messages pre-window

- **WHEN** every message in the queue is timestamped before `window.start`
- **THEN** the extract yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged queue SHALL
produce identical batches in the same order, because filtering depends only
on message metadata and queue delivery order rather than on consumption
state.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged queue
- **THEN** both runs emit the same batches in the same order

### Requirement: Driver failures raise actionable errors and the connection is closed on every path

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[rabbitmq]`. Broker connection and protocol failures during
extraction SHALL raise an error that preserves the original failure for
diagnosis. The connection SHALL be closed whether extraction succeeds or
fails, and no batch SHALL be emitted before the connection is closed.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `rabbitmq` extra installed
- **THEN** the raised error names `balt-etl[rabbitmq]`

#### Scenario: Broker unreachable

- **WHEN** extraction is attempted against a broker that refuses the connection
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Failure mid-extract closes the connection

- **WHEN** the client raises while fetching or decoding messages
- **THEN** the connection is closed, extraction raises an error that includes the original failure, and zero batches are emitted
