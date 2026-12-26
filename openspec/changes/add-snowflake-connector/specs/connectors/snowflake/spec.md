# connectors/snowflake Delta Spec

## Purpose

Window-bounded extraction from Snowflake tables as fixed-schema Arrow
streams: exact half-open window semantics, environment-driven
configuration, deterministic reruns, and spec-driven projection under
schema drift.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to Snowflake as query parameters, and select rows in the
half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 rows are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Configuration comes from arguments or environment

Connection settings SHALL come from constructor arguments or the
`BALT_SNOWFLAKE_*` environment variables through a typed settings class;
the connector MUST NOT hardcode credentials, account ids, or identifiers.
Each configured stream maps to one source table and one timestamp column
used for the window predicate.

#### Scenario: Settings provided via environment

- **WHEN** the connector is constructed without an account and `BALT_SNOWFLAKE_ACCOUNT` is set
- **THEN** extraction uses that account for the connection

#### Scenario: Constructor overrides environment

- **WHEN** an account is passed to the constructor while `BALT_SNOWFLAKE_ACCOUNT` is also set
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
naming `balt-etl[snowflake]`. Authentication failures, missing tables, and
query failures during extraction SHALL raise errors that preserve the
underlying SDK exception for diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `snowflake` extra installed
- **THEN** the raised error names `balt-etl[snowflake]`

#### Scenario: Query failure is chained

- **WHEN** the Snowflake query fails (syntax error, permissions, missing table)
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
