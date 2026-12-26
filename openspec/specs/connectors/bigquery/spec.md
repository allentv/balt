# connectors/bigquery Specification

## Purpose

Extracts fixed-schema, window-bounded streams from Google BigQuery tables so
balt pipelines can load query results into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the source as query parameters, and select rows in the
half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 rows are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Configuration comes from arguments, environment, or ADC

Connection settings SHALL come from constructor arguments or the
`BALT_BIGQUERY_*` environment variables through a typed settings class; the
connector MUST NOT hardcode credentials or project ids. Credentials SHALL
resolve through Application Default Credentials (including
`GOOGLE_APPLICATION_CREDENTIALS`), never through literals in code. Each
configured stream maps to one source table and one timestamp column used for
the window predicate.

#### Scenario: Settings provided via environment

- **WHEN** the connector is constructed without a project id and `BALT_BIGQUERY_PROJECT` is set
- **THEN** extraction uses that project id for the query

#### Scenario: Constructor overrides environment

- **WHEN** a project id is passed to the constructor while `BALT_BIGQUERY_PROJECT` is also set
- **THEN** the constructor value is used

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

### Requirement: SDK, authentication, and query failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[bigquery]`. Authentication failures, missing tables, and
query failures during extraction SHALL raise errors that preserve the
underlying SDK exception for diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `bigquery` extra installed
- **THEN** the raised error names `balt-etl[bigquery]`

#### Scenario: Query failure is chained

- **WHEN** the BigQuery job fails (syntax error, permissions, missing table)
- **THEN** extraction raises an error that includes the original SDK exception as its cause

### Requirement: Schema drift follows the projection rules

The query SHALL select exactly the columns declared by `StreamSpec.schema`
(never `SELECT *`). Source columns not declared by the stream are never read;
a declared column missing from the source SHALL raise an error identifying
the stream, table, and column before any record batch is emitted.

#### Scenario: Source gained column leaves the stream unchanged

- **WHEN** the source table contains a column not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is dropped or renamed in the source
- **THEN** extraction raises naming the stream and column and zero batches are emitted
