# connectors/clickhouse Delta Spec

## Purpose

Extracts fixed-schema, window-bounded streams from ClickHouse tables so balt
pipelines can load ClickHouse data into Iceberg, Delta, or flat files.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the source as bound query parameters, and select rows
whose `time_column` value falls in the half-open interval `[start, end)`.
The connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 rows are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

#### Scenario: Window bounds arrive as bound parameters

- **WHEN** extraction runs against the source
- **THEN** the window bounds are passed as query parameters, never interpolated into the SQL text

### Requirement: Extraction issues read-only queries

The connector SHALL only execute read-only `SELECT` statements against the
source during extraction. It MUST NOT issue inserts, mutations, DDL, or any
other write statement.

#### Scenario: Only SELECT statements are executed

- **WHEN** a recording client observes every statement executed during extraction
- **THEN** each executed statement is a read-only `SELECT`

### Requirement: Configuration comes from arguments or environment

The connection DSN SHALL come from a constructor `dsn` argument or the
`BALT_CLICKHOUSE_DSN` environment variable; the connector MUST NOT hardcode
credentials. Configuration errors SHALL name the environment variable. Each
configured stream maps to one source relation and one timestamp column used
for the window predicate.

#### Scenario: DSN provided via environment

- **WHEN** the connector is constructed without a DSN and `BALT_CLICKHOUSE_DSN` is set
- **THEN** extraction connects using that DSN

#### Scenario: Constructor overrides environment

- **WHEN** a DSN is passed to the constructor while `BALT_CLICKHOUSE_DSN` is also set
- **THEN** the constructor DSN is used

#### Scenario: Missing DSN names the environment variable

- **WHEN** the connector is constructed without a DSN and `BALT_CLICKHOUSE_DSN` is unset
- **THEN** extraction raises an error naming `BALT_CLICKHOUSE_DSN`

#### Scenario: Invalid DSN names the environment variable

- **WHEN** the resolved DSN cannot be parsed as a connection URL
- **THEN** the raised error names `BALT_CLICKHOUSE_DSN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with zero
record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no rows
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order so that repeated
extraction of the same window against an unchanged source produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged table
- **THEN** both runs emit the same batches in the same order

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[clickhouse]`. Connection failures during extraction SHALL
raise an error that preserves the underlying driver failure for diagnosis,
and a client failure while the result stream is being read SHALL raise
rather than returning a truncated result.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `clickhouse` extra installed
- **THEN** the raised error names `balt-etl[clickhouse]`

#### Scenario: Source unreachable

- **WHEN** extraction is attempted against a host that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Client failure mid-extract

- **WHEN** the client fails while rows are being streamed
- **THEN** extraction raises an error that includes the original client error

### Requirement: Schema drift follows the projection rules

The query SHALL select exactly the columns declared by `StreamSpec.schema`
(never `SELECT *`). Source columns not declared by the stream are never read;
a declared column missing from the source SHALL raise an error identifying
the stream, relation, and column before any record batch is emitted.
Requesting an undeclared stream SHALL raise an error listing the declared
stream names.

#### Scenario: Source gained column leaves the stream unchanged

- **WHEN** the source relation contains a column not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is dropped or renamed in the source
- **THEN** extraction raises naming the stream and column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names
