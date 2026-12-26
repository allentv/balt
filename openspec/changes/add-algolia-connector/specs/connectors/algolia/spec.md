# connectors/algolia Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from an Algolia index
so balt pipelines can load search-index data into Iceberg, Delta, or flat
files under the same projection, window, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and select records whose `time_field` value falls
in the half-open interval `[start, end)`. A record whose time value is
missing or NULL SHALL be excluded from every window, exactly as a NULL
time column would be excluded by a SQL range predicate. The connector MUST
NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided at start inclusive and end exclusive

- **WHEN** a record's converted time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Record lacking the time attribute is excluded

- **WHEN** an in-window candidate record has no `time_field` (or a NULL value for it)
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Time values convert per the declared encoding

Each stream SHALL declare a `time_encoding` of `epoch_seconds`,
`epoch_millis`, or `iso8601`, and each `time_field` value SHALL be
converted accordingly to a tz-aware UTC instant: epoch seconds and epoch
milliseconds numerically, ISO 8601 strings via full datetime parsing with
tz-aware values normalized to UTC and naive values interpreted as UTC. A
present but unparseable value SHALL raise an error naming the stream and
the record, with zero batches emitted.

#### Scenario: Each encoding selects the same window

- **WHEN** three streams declare the same instants as `epoch_seconds`, `epoch_millis`, and `iso8601`
- **THEN** each stream selects exactly the records inside the window

#### Scenario: Unparseable time value raises

- **WHEN** an in-window candidate's `time_field` value cannot be parsed per the declared encoding
- **THEN** extraction raises naming the stream and the record and emits zero batches

### Requirement: Numeric time attributes narrow the browse server-side

For streams declaring `epoch_seconds` or `epoch_millis`, the connector
SHALL restrict each browse request to the window with numeric comparisons
on the time attribute — at least `>= start` and `< end` combined as AND —
so records outside the window are not transferred. Streams declaring
`iso8601` SHALL still be extracted correctly without server-side
narrowing. The client-side half-open check remains authoritative for
every record that arrives.

#### Scenario: Window pushed to the index for numeric encodings

- **WHEN** extracting an `epoch_seconds` stream with window `[start, end)`
- **THEN** the browse requests carry numeric comparisons excluding values before start and at or after end

#### Scenario: String timestamps still filter correctly

- **WHEN** extracting an `iso8601` stream whose records span beyond the window
- **THEN** only in-window records are emitted even though no numeric narrowing applies

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding (index, `time_field`,
`time_encoding` plus the `StreamSpec`); the connector MUST NOT introspect
the index to discover streams or columns. Only declared columns SHALL be
requested and read from each record, source fields that are not declared
MUST NOT appear in the output, and an unknown stream name SHALL raise an
error listing the declared stream names.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry attributes not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Undeclared attributes are never read

- **WHEN** extraction runs against records carrying undeclared attributes
- **THEN** the browse request asks only for the declared columns and no undeclared value reaches a batch

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Missing declared column raises before any batch

A declared column other than the time field that is absent (or NULL) on
any in-window record SHALL raise an error identifying the stream and the
missing column before any batch is emitted — records are never NULL-filled
to satisfy the schema.

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from an in-window record
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

### Requirement: Re-extraction of an unchanged index is deterministic

The connector SHALL materialize the in-window records, sort them
lexicographically by the record's unique `objectID`, and emit batches in
that order, so repeated extraction of the same window against an unchanged
index produces identical batches regardless of the index's ranking
settings.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged index
- **THEN** both runs emit the same batches in the same order

#### Scenario: Output order does not follow browse ranking order

- **WHEN** browse returns records in the index's ranking order
- **THEN** emitted records are ordered by `objectID` instead

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Configuration comes from arguments or environment

The application ID and API key SHALL come from constructor `app_id` /
`api_key` arguments or the `BALT_ALGOLIA_APP_ID` / `BALT_ALGOLIA_API_KEY`
environment variables; both are required and have no default. A stream's
index SHALL resolve from the stream's `index`, then the constructor
`index`, then `BALT_ALGOLIA_INDEX`. Configuration errors SHALL name the
environment variable involved.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without credentials and `BALT_ALGOLIA_APP_ID` and `BALT_ALGOLIA_API_KEY` are set
- **THEN** extraction authenticates with those values

#### Scenario: Constructor overrides environment

- **WHEN** credentials or index are passed to the constructor while the matching `BALT_ALGOLIA_*` variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing or invalid configuration names the environment variable

- **WHEN** required configuration cannot be resolved
- **THEN** the raised error names the `BALT_ALGOLIA_*` environment variable involved

### Requirement: Extraction is strictly read-only

The connector SHALL issue only record-browse requests against the index
and MUST NOT create, modify, overwrite, clear, or delete indexes or
records. The API key only needs the `browse` access-control permission.

#### Scenario: No write calls occur

- **WHEN** extraction runs against a fake client that records every method call
- **THEN** only browse and client-lifecycle methods are invoked

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[algolia]`. Host-reachability failures SHALL raise a
connection error preserving the original failure, and API errors (such as
a missing `browse` permission or a nonexistent index) SHALL raise an error
that includes the underlying API error message.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `algolia` extra installed
- **THEN** the raised error names `balt-etl[algolia]`

#### Scenario: All hosts unreachable

- **WHEN** extraction cannot reach any Algolia host
- **THEN** extraction raises an error that includes the original failure

#### Scenario: API error surfaces with its message

- **WHEN** the API rejects a browse request (for example, index not found or missing ACL)
- **THEN** extraction raises an error including the API error message and the underlying exception is chained
