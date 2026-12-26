# connectors/pinecone Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from a Pinecone vector
index's record metadata so balt pipelines can load vector-database records
into Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and emit only records whose `time_field` value falls in the
half-open interval `[start, end)`. The source value SHALL be converted per
the stream's declared `time_encoding` (`epoch_seconds`, `epoch_millis`, or
`iso8601`), all normalized to tz-aware UTC. A record whose time value is
missing or NULL SHALL be excluded from every window. The connector MUST NOT
read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the encoding conversion

- **WHEN** a record's converted time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Record lacking the time field is excluded

- **WHEN** a record in the namespace has no `time_field` (or a NULL value for it)
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Caller-declared bindings scope the extraction

Each stream SHALL be a caller-declared binding: a `StreamSpec`, a metadata
`time_field`, a `time_encoding`, and an optional record-id `prefix`. The
connector MUST NOT introspect the index to discover streams, columns, or
schemas. Records whose id does not start with `prefix` SHALL be excluded
from the stream. Extracting a stream name that was not declared SHALL raise
an error listing the declared stream names.

#### Scenario: Prefix scopes a stream to a record family

- **WHEN** a stream declares prefix `event#` and the namespace holds ids `event#1`, `event#2`, and `other#9`
- **THEN** only `event#1` and `event#2` are considered for the stream

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by the declared schema

Every emitted row SHALL carry the Pinecone record id in the declared `id`
string column plus the declared columns read from record metadata. A
metadata copy of `id` MUST NOT override the record id, and metadata fields
that are not declared columns MUST NOT appear in the output. A stream whose
schema lacks a string `id` column or a tz-aware timestamp `time_field`
column SHALL be rejected when the connector is constructed.

#### Scenario: Record id is emitted without duplicating it into metadata

- **WHEN** an in-window record's metadata has no `id` key
- **THEN** the emitted row's `id` column still carries the record id

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** in-window records carry metadata fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Stream schema missing id or time field is rejected

- **WHEN** a stream's schema omits the `id` string column or the `time_field` timestamp column
- **THEN** constructing the connector raises naming the stream and the missing column

### Requirement: Declared column drift raises before any batch

A declared column missing or NULL on any in-window record SHALL raise an
error naming the stream and the missing columns before any batch is
emitted. Because the whole window is validated before emission, zero
batches are delivered whenever such a record exists.

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column (other than the time field) is absent from an in-window record's metadata
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Empty window passes validation

- **WHEN** the window matches no records
- **THEN** validation succeeds and the extract yields zero batches

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor `api_key` argument or
`BALT_PINECONE_API_KEY`; the index name from `index` or
`BALT_PINECONE_INDEX`; an optional control-plane endpoint from
`environment` or `BALT_PINECONE_ENVIRONMENT`; and the namespace from
`namespace` or `BALT_PINECONE_NAMESPACE` (empty selects the index's default
namespace). Constructor arguments SHALL override environment values, and
configuration errors SHALL name the environment variable involved.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and the `BALT_PINECONE_*` variables are set
- **THEN** extraction targets the configured index and namespace using that API key

#### Scenario: Constructor overrides environment

- **WHEN** an index is passed to the constructor while `BALT_PINECONE_INDEX` is also set
- **THEN** the constructor's index is used

#### Scenario: Missing API key names the environment variable

- **WHEN** no `api_key` argument and no `BALT_PINECONE_API_KEY` are provided
- **THEN** extraction raises an error naming `BALT_PINECONE_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL deduplicate enumerated records by record id and emit
rows sorted by record id, so repeated extraction of the same window against
an unchanged index produces identical batches in the same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged index
- **THEN** both runs emit the same batches in the same order

#### Scenario: Overlapping pages do not duplicate records

- **WHEN** pagination returns the same record id on two pages
- **THEN** the record is emitted exactly once

### Requirement: Extraction performs read-only operations

Extraction SHALL use only read operations: resolving the configured index,
enumerating and fetching records, and closing the client. It MUST NOT
upsert, update, delete, import, or otherwise mutate index state.

#### Scenario: Write operations are never invoked

- **WHEN** extraction runs against a client whose mutating methods raise
- **THEN** extraction completes successfully without calling them

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[pinecone]`. Client, index-resolution, and record-fetch
failures during extraction SHALL raise errors that preserve the original
failure for diagnosis; an index that cannot be resolved SHALL also name
`BALT_PINECONE_INDEX`.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `pinecone` extra installed
- **THEN** the raised error names `balt-etl[pinecone]`

#### Scenario: Unresolvable index names the environment variable

- **WHEN** extraction targets an index name the service does not know
- **THEN** the raised error names `BALT_PINECONE_INDEX` and includes the original failure

#### Scenario: Service failure mid-extract

- **WHEN** the service refuses a record-fetch page while paging results
- **THEN** extraction raises an error that includes the original failure and emits zero batches
