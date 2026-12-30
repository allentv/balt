# connectors/kafka Delta Spec

## Purpose

Extract fixed-schema, window-bounded message streams from Kafka topics so balt
pipelines can load event streams into Iceberg, Delta, or flat files under the
same projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: for every partition of the bound topic it SHALL start at the first
offset whose message timestamp is at or after `window.start` and emit only
messages whose timestamp falls in the half-open interval `[start, end)`.
Partitions with no message at or after `start` SHALL be skipped as exhausted,
and the connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against messages timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 messages are emitted

#### Scenario: Partition with no message at or after start is skipped

- **WHEN** one partition of the bound topic holds only messages timestamped before `window.start`
- **THEN** that partition is skipped and the remaining partitions are still extracted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the messages inside that historical window

### Requirement: Emission order is deterministic across partitions

The connector SHALL emit messages ordered by ascending partition number and
then ascending offset within each partition, regardless of the order in which
the broker delivers messages across partitions, so an unchanged window always
yields the same sequence of records.

#### Scenario: Interleaved partition deliveries are reordered

- **WHEN** messages from two partitions are delivered interleaved by the broker
- **THEN** emitted records are ordered by partition, then by offset within each partition

### Requirement: Every record carries the fixed envelope

Every emitted record SHALL carry exactly the fixed envelope columns: `topic`
(string), `partition` (int32), `offset` (int64), `timestamp` (the broker
message timestamp as tz-aware UTC), `key` (string, nullable), `headers`
(string, compact JSON encoding of the message headers), and `value` (string,
nullable). A message whose broker timestamp is unavailable SHALL raise an
error naming the stream, partition, and offset before any batch is emitted.

#### Scenario: Envelope columns are populated from the message

- **WHEN** a message is emitted
- **THEN** its envelope carries the message's topic, partition, offset, broker timestamp, key, headers, and value

#### Scenario: Tombstoned message keeps a NULL value

- **WHEN** a message has a null value (tombstone) and the stream declares no payload columns
- **THEN** the record is emitted with `value` NULL and the envelope intact

#### Scenario: Message without a broker timestamp raises

- **WHEN** an in-window message reports no timestamp from the broker
- **THEN** extraction raises naming the stream, partition, and offset with zero batches emitted

### Requirement: Streams are caller-declared bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec` and a topic
name; the connector MUST NOT introspect topics to discover streams or columns.
Envelope columns SHALL be populated from the message itself, and any other
declared column SHALL be projected from the message `value` parsed as a JSON
object. An extract with a stream name that was not declared SHALL raise an
error listing the declared stream names.

#### Scenario: No topic introspection

- **WHEN** the connector is constructed with stream bindings for two topics
- **THEN** `streams()` returns exactly those declared specs without contacting the broker

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Payload columns come from the JSON value

- **WHEN** a stream declares payload columns beyond the envelope and a message value is a JSON object containing them
- **THEN** those columns are projected from the parsed value alongside the envelope

### Requirement: Schema drift cannot widen or silently null-fill output

Source fields that are not declared MUST NOT appear in the output: extra JSON
keys in a message value SHALL never widen the emitted schema. A declared
payload column absent from any in-window message SHALL raise an error naming
the stream and the column with zero batches emitted, as SHALL a non-JSON or
tombstoned (`null`) message value when payload columns are declared. The
connector MUST NOT null-fill missing declared columns.

#### Scenario: Added source field leaves the stream unchanged

- **WHEN** message values in the window carry JSON keys not present in the declared schema
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared payload column missing raises with zero batches

- **WHEN** an in-window message value lacks a declared payload column
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Non-JSON value with declared payload columns raises

- **WHEN** payload columns are declared and an in-window message value is not a JSON object
- **THEN** extraction raises an actionable error with zero batches emitted

### Requirement: Configuration comes from arguments or environment

The broker list SHALL come from a constructor `bootstrap_servers` argument or
the `BALT_KAFKA_BOOTSTRAP_SERVERS` environment variable, defaulting to
`localhost:9092` when neither is provided. Optional
`BALT_KAFKA_SECURITY_PROTOCOL`, `BALT_KAFKA_SASL_MECHANISM`,
`BALT_KAFKA_SASL_USERNAME`, and `BALT_KAFKA_SASL_PASSWORD` SHALL configure
authenticated clusters. Configuration errors SHALL name the offending
environment variable.

#### Scenario: Broker list provided via environment

- **WHEN** the connector is constructed without `bootstrap_servers` and `BALT_KAFKA_BOOTSTRAP_SERVERS` is set
- **THEN** extraction connects to the brokers named by that variable

#### Scenario: Constructor overrides environment

- **WHEN** `bootstrap_servers` is passed to the constructor while `BALT_KAFKA_BOOTSTRAP_SERVERS` is also set
- **THEN** the constructor value is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** a configuration value rejected by the client library prevents the consumer from being created
- **THEN** the raised error names the environment variable that supplied it

### Requirement: Extraction is strictly read-only

Extraction SHALL be strictly read-only: it MUST NOT commit, store, or
otherwise persist offsets, SHALL use manual partition assignment only, and
SHALL use a unique throwaway consumer group per extract, so extraction cannot
disturb any real consumer group's committed offsets.

#### Scenario: No offsets are ever committed

- **WHEN** an extraction runs to completion or fails partway
- **THEN** no offset commit or store operation is issued for any consumer group

#### Scenario: Manual assignment only

- **WHEN** extraction begins
- **THEN** partitions are assigned directly rather than subscribed through group rebalancing

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no messages — including an empty window and a topic
whose partitions are all exhausted — extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no messages on any partition
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: All partitions exhausted

- **WHEN** every partition of the bound topic ends before `window.start`
- **THEN** the extract yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged topic SHALL
produce identical batches in the same order, because per-partition start
offsets are resolved from broker message timestamps rather than from any
consumption state.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged topic
- **THEN** both runs emit the same batches in the same order

### Requirement: Driver failures raise actionable errors and the consumer is closed on every path

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[kafka]`. Broker connection and protocol failures during
extraction SHALL raise an error that preserves the original failure for
diagnosis. The consumer SHALL be closed whether extraction succeeds or
fails, and no batch SHALL be emitted before the consumer is closed.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `kafka` extra installed
- **THEN** the raised error names `balt-etl[kafka]`

#### Scenario: Broker unreachable

- **WHEN** extraction is attempted against brokers that refuse connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Failure mid-extract closes the consumer

- **WHEN** the client raises while resolving offsets or consuming messages
- **THEN** the consumer is closed, extraction raises an error that includes the original failure, and zero batches are emitted
