# connectors/qdrant Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from a Qdrant
collection's point payloads so balt pipelines can load vector-database data
into Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose payload `time_field` value falls in the
half-open interval `[start, end)`. The comparison is performed by the
connector after reading points, using the stream's declared time encoding.
The connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the encoding conversion

- **WHEN** a record's converted time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Time field values convert per the stream's encoding

Each record's `time_field` value SHALL be converted according to the
stream's declared `time_encoding`: `epoch_seconds` and `epoch_millis`
numeric values, or `iso8601` timestamp strings, all normalized to tz-aware
UTC. A record whose time value is missing or NULL SHALL be excluded from
every window, exactly as a NULL time column would be excluded by a SQL
range predicate; a present but unparseable value SHALL raise an error
naming the stream before any batch is emitted.

#### Scenario: Each time encoding converts to the same window

- **WHEN** three streams declare the same instants as `epoch_seconds`, `epoch_millis`, and `iso8601`
- **THEN** each stream selects exactly the records inside the window

#### Scenario: Missing time field is excluded

- **WHEN** a point's payload has no `time_field` (or a NULL value for it)
- **THEN** the point is skipped and no batch contains it

#### Scenario: Unparseable time value raises

- **WHEN** a point's `time_field` value does not parse under the declared encoding
- **THEN** extraction raises naming the stream and emits zero batches

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding (`collection`, `time_field`,
`time_encoding` plus the `StreamSpec`); the connector MUST NOT introspect
the collection to discover streams or columns. Only declared payload
fields SHALL appear in the output, and a declared column missing (or NULL)
on any in-window record SHALL raise an error identifying the stream and the
missing column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** payloads in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column (other than the time field) is absent from an in-window record
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Extraction is read-only and payload-only

The connector SHALL read only through the client's scroll operation and
MUST NOT create, update, or delete collections or points. Output records
SHALL contain only declared payload fields; stored vectors MUST NOT be
requested or emitted, and a point's id SHALL NOT appear as a record column.

#### Scenario: Vectors are never fetched or emitted

- **WHEN** a point in the window carries a stored vector
- **THEN** the emitted batch contains only the declared payload columns and no vector data

#### Scenario: No writes occur

- **WHEN** extraction runs against a collection
- **THEN** the collection's points and configuration are unchanged

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records in the scroll API's point-id ascending
order and paginate with the returned continuation offset, so repeated
extraction of the same window against an unchanged collection produces
identical batches in identical order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged collection
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination does not duplicate or reorder records

- **WHEN** a window spans multiple scroll pages
- **THEN** each matching point is emitted exactly once in point-id order

### Requirement: Configuration comes from arguments or environment

The server URL SHALL come from a constructor `url` argument or the
`BALT_QDRANT_URL` environment variable, defaulting to
`http://localhost:6333` when neither is provided; the API key SHALL come
from a constructor `api_key` argument or `BALT_QDRANT_API_KEY` and is
optional. Configuration errors SHALL name the environment variable that
supplied the failing value.

#### Scenario: URL provided via environment

- **WHEN** the connector is constructed without a url and `BALT_QDRANT_URL` is set
- **THEN** extraction connects using that URL

#### Scenario: Constructor overrides environment

- **WHEN** a url and api key are passed to the constructor while both environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** the resolved URL cannot be used to connect
- **THEN** the raised error names `BALT_QDRANT_URL`

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[qdrant]`. Transport/connection failures and server-side
command failures during extraction SHALL raise an error that preserves the
underlying failure for diagnosis, and reads that fail SHALL emit zero
batches.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `qdrant` extra installed
- **THEN** the raised error names `balt-etl[qdrant]`

#### Scenario: Server unreachable

- **WHEN** extraction is attempted against a server that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Command failure mid-extract

- **WHEN** the server rejects a scroll request (for example, an unknown collection)
- **THEN** extraction raises an error that includes the original client error and emits zero batches
