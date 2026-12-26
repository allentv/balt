# connectors/iceberg Delta Spec

## Purpose

Defines window-bounded extraction from Iceberg tables (any REST or
service-catalog hosting — Amazon S3 Tables, AWS Glue, Lakekeeper, Apache
Polaris — plus SQL catalogs), so lakehouse data can be restated or fanned
out through the same connector contract as database and SaaS sources.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the source as an Iceberg boolean row filter, and
select rows in the half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 rows are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Configuration comes from arguments or environment

The catalog name SHALL come from constructor arguments or the
`BALT_ICEBERG_CATALOG` environment variable; catalog properties come from
the constructor, falling back to pyiceberg's own environment
configuration. The connector MUST NOT hardcode credentials. Each
configured stream maps to one Iceberg table identifier and one timestamp
column used for the window predicate.

#### Scenario: Catalog name provided via environment

- **WHEN** the connector is constructed without a catalog name and `BALT_ICEBERG_CATALOG` is set
- **THEN** extraction resolves the catalog under that name

#### Scenario: Constructor overrides environment

- **WHEN** a catalog name is passed to the constructor while `BALT_ICEBERG_CATALOG` is also set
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
extraction of the same window against an unchanged table (same snapshot)
produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged table
- **THEN** both runs emit the same batches in the same order

### Requirement: SDK, catalog, and query failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[iceberg]`. A missing table SHALL raise an error naming
the stream and identifier, and catalog/request failures SHALL raise errors
that preserve the underlying pyiceberg exception as their cause.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `iceberg` extra installed
- **THEN** the raised error names `balt-etl[iceberg]`

#### Scenario: Missing table is chained

- **WHEN** the configured table does not exist in the catalog
- **THEN** extraction raises an error naming the stream and identifier with the catalog exception as its cause

### Requirement: Schema drift follows the projection rules

The scan SHALL project exactly the columns declared by
`StreamSpec.schema` (never `*`), and the connector SHALL verify those
columns against the table's Iceberg schema before scanning. Source columns
not declared by the stream are never read; a declared column missing from
the table SHALL raise an error identifying the stream, table, and column
before any record batch is emitted.

#### Scenario: Source gained column leaves the stream unchanged

- **WHEN** the table contains a column not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is dropped or renamed in the table
- **THEN** extraction raises naming the stream and column and zero batches are emitted
