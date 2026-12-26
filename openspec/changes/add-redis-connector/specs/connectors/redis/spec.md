# connectors/redis Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from a Redis keyspace
so balt pipelines can load key-value data into Iceberg, Delta, or flat files
under the same projection, window, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `time_field` value falls in the half-open
interval `[start, end)`. The comparison SHALL convert the source value
according to the stream's declared `time_encoding`: `epoch_seconds` and
`epoch_millis` integers, or `iso8601` timestamp strings, all normalized to
tz-aware UTC. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the encoding conversion

- **WHEN** a record's converted time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Each time encoding converts to the same window

- **WHEN** three streams declare the same instants as `epoch_seconds`, `epoch_millis`, and `iso8601`
- **THEN** each stream selects exactly the records inside the window

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Time values that are missing or unparseable never emit batches

A record whose `time_field` value is missing or NULL SHALL be excluded from
every window, exactly as a NULL time column would be excluded by a SQL range
predicate. An in-window record whose time value is present but unparseable
SHALL raise an error naming the stream and the key before any batch is
emitted.

#### Scenario: Key lacking the time field is excluded

- **WHEN** a matching key's record has no `time_field` (or a NULL value for it)
- **THEN** the key is skipped and no batch contains it

#### Scenario: Unparseable time value raises with zero batches

- **WHEN** an in-window record's `time_field` value cannot be converted per its `time_encoding`
- **THEN** extraction raises naming the stream and the key and emits zero batches

### Requirement: Key-type dispatch determines how a record is read

For every collected key the connector SHALL dispatch on the key's Redis
type: hash keys are read as records of declared fields; string keys are read
as JSON objects; keys of any other type (list, set, sorted set, stream,
etc.) SHALL be excluded because they cannot carry the declared record shape.
A string key whose value is not a JSON object SHALL raise an error naming
the key before any batch is emitted.

#### Scenario: Hash key yields its declared fields

- **WHEN** a matching key holds a hash containing the stream's declared columns
- **THEN** the record is emitted with exactly those columns

#### Scenario: String key yields its JSON fields

- **WHEN** a matching key holds a JSON object string with the stream's declared columns
- **THEN** the record is emitted with exactly those columns

#### Scenario: Non-record key types are excluded

- **WHEN** a matching key holds a list, set, or sorted set
- **THEN** the key is skipped and never read

#### Scenario: Malformed string value raises

- **WHEN** a matching string key holds a value that is not a JSON object
- **THEN** extraction raises an error naming the key and emits zero batches

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding (`pattern`, `time_field`,
`time_encoding` plus the `StreamSpec`); the connector MUST NOT introspect
the keyspace to discover streams or columns. Only declared columns SHALL be
read from each record, and source fields that are not declared MUST NOT
appear in the output.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

### Requirement: Projection violations raise before any batch is emitted

A declared column other than the time field that is absent or NULL on any
in-window record SHALL raise an error identifying the stream and the missing
column before any batch is emitted; the connector MUST NOT emit NULL-filled
batches. Extracting an undeclared stream name SHALL raise an error listing
the declared stream names.

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column (other than the time field) is absent from an in-window record
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Configuration comes from arguments or environment

The server URL SHALL come from a constructor `url` argument or the
`BALT_REDIS_URL` environment variable, defaulting to
`redis://localhost:6379/0` when neither is provided. Configuration errors
SHALL name the environment variable.

#### Scenario: URL provided via environment

- **WHEN** the connector is constructed without a url and `BALT_REDIS_URL` is set
- **THEN** extraction connects using that URL

#### Scenario: Constructor overrides environment

- **WHEN** a url is passed to the constructor while `BALT_REDIS_URL` is also set
- **THEN** the constructor url is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** the resolved URL cannot be used to connect
- **THEN** the raised error names `BALT_REDIS_URL`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL collect keys with SCAN, deduplicate repeated SCAN
results, sort them lexicographically by key, and emit records in that order,
so repeated extraction of the same window against an unchanged source
produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged keyspace
- **THEN** both runs emit the same batches in the same order

#### Scenario: SCAN repetition does not duplicate records

- **WHEN** the keyspace scan returns the same key more than once
- **THEN** the key's record is emitted exactly once

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[redis]`. Client connection and command failures during
extraction SHALL raise an error that preserves the underlying failure for
diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `redis` extra installed
- **THEN** the raised error names `balt-etl[redis]`

#### Scenario: Server unreachable

- **WHEN** extraction is attempted against a server that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Client failure mid-extract

- **WHEN** the client raises while reading records
- **THEN** extraction raises an error that includes the original client error and emits zero batches
