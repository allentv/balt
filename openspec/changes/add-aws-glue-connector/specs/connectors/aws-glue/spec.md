# connectors/aws-glue Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of AWS Glue Data Catalog
metadata — databases, tables, column schemas, and partitions as Arrow rows —
so balt pipelines can mirror the catalog into Iceberg, Delta, or flat files
under the same projection, window, idempotency, and failure obligations as
the other connectors. The scope is catalog metadata only; the table data
itself lives in S3 and is out of scope.

## ADDED Requirements

### Requirement: The connector exposes four fixed metadata streams

The connector SHALL expose exactly four streams with module-level declared
schemas: `databases` (catalog database definitions) windowed on
`create_time`, `tables` (table definitions) on `update_time`, `columns`
(flattened column definitions) on the owning table's `update_time`, and
`partitions` (partition rows) on `creation_time`. Every timestamp field
SHALL be tz-aware UTC, and each stream SHALL default to partition overwrite
keyed on its window column so reruns and backfills stay idempotent.

#### Scenario: Streams are declared, not discovered

- **WHEN** the connector is constructed
- **THEN** `streams()` returns exactly the four declared specs without contacting Glue

#### Scenario: Columns stream flattens table schema definitions

- **WHEN** extracting the `columns` stream
- **THEN** each row carries the database and table name, column name, data type, comment, ordinal position, and partition-key flag as declared by the table's schema

#### Scenario: Each stream windows on its own catalog timestamp

- **WHEN** extracting a window for one of the four streams
- **THEN** only rows whose stream window column falls in the half-open window are emitted

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and enforce the half-open interval `[start, end)` on the stream's
window column (`create_time`, `update_time`, or `creation_time` as declared
for the stream), regardless of API pagination. The connector MUST NOT read
wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting the `tables` stream with window `[10:00, 12:00)` against tables whose `update_time` is 09:59, 10:00, 11:59, and 12:00
- **THEN** only the tables updated at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Extraction is read-only and metadata-only

Extraction SHALL call only read APIs (`GetDatabases`, `GetTables`,
`GetPartitions`); the connector MUST NOT create, update, or delete any
catalog object and MUST NOT read table data from S3 or any other storage
location. Only metadata fields returned by the catalog APIs SHALL be
emitted.

#### Scenario: Only read APIs are called

- **WHEN** extraction runs for any stream
- **THEN** the only Glue operations issued are `GetDatabases`, `GetTables`, and `GetPartitions` as the stream requires

#### Scenario: No table data is read

- **WHEN** extracting the `tables` stream from a catalog whose tables point at S3 locations
- **THEN** the emitted rows contain only catalog metadata and no table data is accessed

### Requirement: Pagination and partition fan-out cover the whole catalog

The connector SHALL follow every `NextToken` page of `GetDatabases`,
`GetTables`, and `GetPartitions`. The `tables` and `columns` streams SHALL
enumerate tables across every in-scope database, and the `partitions`
stream SHALL enumerate partitions for every table in every in-scope
database before applying the window filter.

#### Scenario: Window spanning multiple pages

- **WHEN** a catalog query returns more rows than one page holds
- **THEN** extraction follows every `NextToken` and considers all returned rows

#### Scenario: Partitions are gathered across tables

- **WHEN** in-window partitions exist in tables of two different databases
- **THEN** extraction emits rows for both tables' partitions

#### Scenario: Scoping limits the databases queried

- **WHEN** the connector is constructed with a `databases` scope of two database names
- **THEN** only those databases are queried for the `tables`, `columns`, and `partitions` streams

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by each
`StreamSpec.schema`. Response fields that are not declared MUST NOT appear
in the output, and a declared field absent from every row of a successful
extraction SHALL raise an error identifying the stream and the field before
any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** Glue returns additional metadata fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every row of a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `description`) is present in the response structure but absent for some rows
- **THEN** extraction succeeds and those rows emit NULL for that field

### Requirement: Configuration comes from arguments or environment

Region and catalog id SHALL come from constructor arguments or the
`BALT_AWS_GLUE_REGION` and `BALT_AWS_GLUE_CATALOG_ID` environment variables,
in that precedence order, with unset values deferring to the AWS SDK's
standard region resolution; credentials SHALL come from the AWS SDK's
standard credential chain, and the connector MUST NOT define its own
credential variables or hardcode credentials. Missing configuration SHALL
raise an error naming the offending environment variable.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and the environment variables are set
- **THEN** extraction uses the region and catalog id named by those variables

#### Scenario: Constructor overrides environment

- **WHEN** `catalog_id` is passed to the constructor while `BALT_AWS_GLUE_CATALOG_ID` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no region is set in arguments, environment, or SDK configuration
- **THEN** extraction raises an error naming `BALT_AWS_GLUE_REGION`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows — including a window older than every
catalog object — extraction SHALL complete successfully and yield zero
record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no catalog rows for the stream
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged catalog SHALL
produce identical batches in the same order: rows SHALL be sorted by their
window column with stable identity tie-breakers (`name` for databases;
`database_name`, `name` for tables; `database_name`, `table_name`, `ordinal`
for columns; `database_name`, `table_name`, partition values for
partitions).

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged catalog
- **THEN** both runs emit the same batches in the same order

### Requirement: SDK failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[aws-glue]`. Glue API failures during extraction SHALL
raise an error that preserves the original failure for diagnosis, and no
partial batches SHALL be emitted from a failed extraction.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `aws-glue` extra installed
- **THEN** the raised error names `balt-etl[aws-glue]`

#### Scenario: API failure

- **WHEN** Glue returns an access-denied or not-found error for a catalog query
- **THEN** extraction raises an error that includes the original API failure and emits zero batches
