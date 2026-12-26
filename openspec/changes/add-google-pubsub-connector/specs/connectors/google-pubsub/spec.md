# connectors/google-pubsub Delta Spec

## Purpose

Extract fixed-schema, window-bounded message streams from Google Cloud
Pub/Sub pull subscriptions so balt pipelines can load event streams into
Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and emit only messages whose server-assigned `publish_time` falls
in the half-open UTC interval `[window.start, window.end)`. Messages
published before `window.start` SHALL be skipped as pre-window backlog, and
the connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against messages published at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 messages are emitted

#### Scenario: Pre-window backlog does not appear in the output

- **WHEN** the subscription backlog contains messages published before `window.start`
- **THEN** those messages are skipped and only in-window messages are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the messages inside that historical window

### Requirement: Extraction stops at the window frontier

The connector SHALL keep pulling while a pull response contains at least one
message with `publish_time` before `window.end`, and SHALL stop at the first
response in which every message is at or after `window.end`. Empty responses
SHALL be tolerated only up to a bounded number of consecutive pulls, and the
stop decision MUST NOT use wall-clock time.

#### Scenario: Frontier response ends extraction

- **WHEN** a pull response contains only messages published at or after `window.end`
- **THEN** extraction stops pulling and emits the in-window messages collected so far

#### Scenario: Empty backlog ends extraction

- **WHEN** pull responses return no messages for the bounded consecutive-empty allowance
- **THEN** extraction completes successfully without waiting indefinitely

#### Scenario: Pre-window responses keep extraction running

- **WHEN** a pull response contains only messages published before `window.start`
- **THEN** extraction continues pulling, because the window frontier has not been passed

### Requirement: Emission order is deterministic and redelivery is deduplicated

The connector SHALL emit records ordered by ascending `publish_time` and
then ascending `message_id`. A message returned by more than one pull
response within one extract SHALL be emitted exactly once, keyed by its
server-assigned `message_id`.

#### Scenario: Interleaved deliveries are reordered

- **WHEN** pull responses return messages out of publish order
- **THEN** emitted records are ordered by `publish_time`, then `message_id` within equal timestamps

#### Scenario: Redelivered message is emitted once

- **WHEN** the same `message_id` appears in two pull responses during one extract
- **THEN** exactly one record is emitted for it

### Requirement: Every record carries the fixed envelope

Every emitted record SHALL carry exactly the fixed envelope columns:
`topic` (string), `message_id` (string), `publish_time` (timestamp as
tz-aware UTC), `ordering_key` (string, nullable), `attributes` (string,
compact JSON object), and `data` (string, nullable). `topic` SHALL be
resolved from the bound subscription's topic; a message with no
`publish_time` SHALL raise naming the stream and message id with zero
batches, as SHALL `data` bytes that are not valid UTF-8.

#### Scenario: Envelope columns are populated from the message

- **WHEN** a message is emitted
- **THEN** its envelope carries the subscription's topic, the message id, publish time, ordering key, attributes JSON, and decoded data

#### Scenario: Message without a publish time raises

- **WHEN** an otherwise in-window message has no `publish_time`
- **THEN** extraction raises naming the stream and message id with zero batches emitted

#### Scenario: Message with empty data keeps a NULL data column

- **WHEN** a message carries attributes but no data bytes and the stream declares no payload columns
- **THEN** the record is emitted with `data` NULL and the envelope intact

#### Scenario: Non-UTF-8 data raises

- **WHEN** an in-window message's `data` bytes are not valid UTF-8
- **THEN** extraction raises naming the stream and message id with zero batches emitted

### Requirement: Streams are caller-declared bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec` and a
subscription name or full resource path; the connector MUST NOT introspect
subscriptions or topics to discover streams or columns. Envelope columns
SHALL be populated from the message or the subscription's topic, and any
other declared column SHALL be projected from `data` parsed as a JSON object.
An extract with a stream name that was not declared SHALL raise an error
listing the declared stream names.

#### Scenario: No subscription introspection at construction

- **WHEN** the connector is constructed with stream bindings for two subscriptions
- **THEN** `streams()` returns exactly those declared specs without contacting the service

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Payload columns come from the JSON data

- **WHEN** a stream declares payload columns beyond the envelope and a message's data is a JSON object containing them
- **THEN** those columns are projected from the parsed value alongside the envelope

### Requirement: Schema drift cannot widen or silently null-fill output

Source fields that are not declared MUST NOT appear in the output: extra
JSON keys in a message's data SHALL never widen the emitted schema. A
declared payload column absent from any in-window message SHALL raise an
error naming the stream and the column with zero batches emitted, as SHALL
non-JSON or empty (`NULL`) data when payload columns are declared. The
connector MUST NOT null-fill missing declared columns.

#### Scenario: Added source field leaves the stream unchanged

- **WHEN** message data in the window carries JSON keys not present in the declared schema
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared payload column missing raises with zero batches

- **WHEN** an in-window message's data lacks a declared payload column
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Non-JSON data with declared payload columns raises

- **WHEN** payload columns are declared and an in-window message's data is not a JSON object
- **THEN** extraction raises an actionable error with zero batches emitted

### Requirement: Configuration comes from arguments or environment

A bare subscription name SHALL be resolved against the constructor
`project_id` argument or the `BALT_GOOGLE_PUBSUB_PROJECT_ID` environment
variable, while a full `projects/{project}/subscriptions/{name}` path SHALL
need neither. Credentials SHALL come from the Google client library's
standard environment (including `GOOGLE_APPLICATION_CREDENTIALS` and the
emulator variable), and configuration errors SHALL name the offending
environment variable.

#### Scenario: Bare subscription resolved from the environment

- **WHEN** a stream binds a bare subscription name and `BALT_GOOGLE_PUBSUB_PROJECT_ID` is set
- **THEN** extraction addresses that subscription in the named project

#### Scenario: Constructor overrides environment

- **WHEN** `project_id` is passed to the constructor while `BALT_GOOGLE_PUBSUB_PROJECT_ID` is also set
- **THEN** the constructor value is used

#### Scenario: Missing project configuration names the environment variable

- **WHEN** a stream binds a bare subscription name and neither the constructor nor the environment provides a project
- **THEN** the raised configuration error names `BALT_GOOGLE_PUBSUB_PROJECT_ID`

### Requirement: Extraction is strictly read-only

Extraction SHALL be strictly read-only: the connector MUST NOT acknowledge
any message, so nothing is ever marked processed, SHALL release every pulled
`ack_id` with a zero acknowledgment deadline once reading finishes, and
MUST NOT create, seek, patch, or delete subscriptions — leaving the backlog
available to other consumers and to re-extraction.

#### Scenario: No message is ever acknowledged

- **WHEN** an extraction runs to completion or fails partway
- **THEN** zero acknowledge calls are issued for every message received

#### Scenario: Every pulled message is released after reading

- **WHEN** extraction finishes reading, whether it succeeds or raises
- **THEN** every pulled `ack_id` has been released for immediate redelivery

#### Scenario: Subscription state is never mutated

- **WHEN** extraction runs against a subscription
- **THEN** no seek, patch, create, or delete operation is issued

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no messages — including an empty window and a
subscription whose backlog lies entirely outside the window — extraction
SHALL complete successfully and yield zero record batches whose schema
equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no messages
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: Entire backlog past the window

- **WHEN** every available message was published at or after `window.end`
- **THEN** the extract yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged subscription
backlog SHALL produce identical batches in the same order, because window
bounds come from server-assigned `publish_time` rather than consumption
state and because nothing is acknowledged, so the backlog is restored by the
release step after every extract.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged subscription
- **THEN** both runs emit the same batches in the same order

### Requirement: Driver failures raise actionable errors and messages are released on every path

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[google-pubsub]`. Service connection and API failures during
extraction SHALL raise an error that preserves the original failure for
diagnosis. The client SHALL be closed and every pulled message released
whether extraction succeeds or fails, and no batch SHALL be emitted before
that release happens.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `google-pubsub` extra installed
- **THEN** the raised error names `balt-etl[google-pubsub]`

#### Scenario: Service unreachable

- **WHEN** extraction is attempted against a service that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Failure mid-extract still releases messages

- **WHEN** the client raises while looking up the subscription or pulling messages
- **THEN** already-pulled messages are released, the client is closed, extraction raises an error that includes the original failure, and zero batches are emitted
