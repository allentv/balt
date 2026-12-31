# writers/iceberg Delta Spec

## Purpose

Defines the behavior contract for loading balt streams into Iceberg tables
through the pyiceberg-backed writer: write modes as copy-on-write operations,
table bootstrap from the declared schema, empty-load safety, streaming versus
materialized write paths, and caller-supplied catalog configuration.

## ADDED Requirements

### Requirement: Write modes map onto copy-on-write operations

Each write mode SHALL map onto Iceberg copy-on-write table operations:
`append` adds the load's rows; `overwrite_partition` replaces the rows
matching an explicit overwrite filter, otherwise exactly the partitions
present in the load, or the whole table when `partition_by` is empty;
`merge` replaces rows whose `spec.primary_key` appears in the load and
leaves every other row untouched.

#### Scenario: Partitioned overwrite touches only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"` and no overwrite filter
- **THEN** only rows of that partition are replaced; rows in every other partition remain untouched

#### Scenario: Merge upserts on the primary key

- **WHEN** loading rows where some primary keys exist in the table and others are new with `write_mode="merge"`
- **THEN** existing rows are updated, new rows are inserted, and no key appears twice

#### Scenario: NULL key components are inserted without matching

- **WHEN** a loaded row has a NULL value in a `primary_key` component under `write_mode="merge"`
- **THEN** the row is added without matching any existing row, following SQL MERGE semantics

### Requirement: Overwrites never write equality deletes

Overwrites and merges SHALL be expressed as predicate-based copy-on-write:
the writer MUST NOT write Iceberg v2 equality deletes (SPEC 4.3), so
Unity Catalog, AWS Glue Iceberg REST, and Lakekeeper behave identically.

#### Scenario: Same semantics on every catalog backend

- **WHEN** an overwrite or merge runs against Unity Catalog, AWS Glue Iceberg REST, or Lakekeeper
- **THEN** the same rows are replaced through predicate-based copy-on-write, with no equality-delete files written

### Requirement: A missing table is bootstrapped from the declared schema

When the target table does not exist, the writer SHALL create it from
`StreamSpec.schema` before writing, then add identity partitioning for each
`spec.partition_by` column. The load MUST NOT drive the schema: no columns
or types are inferred from the data.

#### Scenario: Fresh destination gets the declared schema

- **WHEN** writing to a table that does not exist in the catalog
- **THEN** the table is created with exactly the declared columns and types, partitioned by identity transform on each `spec.partition_by` column

#### Scenario: Data never drives the schema

- **WHEN** loaded rows would produce values outside the declared columns
- **THEN** the table structure remains exactly the declared schema

### Requirement: Empty loads follow the data-plane empty-load rules

The empty-load rules of section 4.4 apply: an empty `overwrite_partition`
load with `partition_by` declared and no explicit filter MUST be a no-op so
unrelated partitions survive; an explicit filter with an empty load MUST
still replace the rows it matches; an empty overwrite on an unpartitioned
table replaces the whole table; an empty `merge` load MUST NOT change
anything.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no overwrite filter
- **THEN** no rows are deleted, unrelated partitions are untouched, and no error is raised

#### Scenario: Empty load with explicit filter clears matching rows

- **WHEN** an empty load runs with an overwrite filter (e.g. an expression built from the `ExtractWindow`)
- **THEN** the rows matching the filter are replaced and nothing is added

#### Scenario: Empty merge changes nothing

- **WHEN** an empty load runs with `write_mode="merge"`
- **THEN** the table's rows are unchanged and no error is raised

### Requirement: Appends stream and replacements materialize per the protocol

An unpartitioned `append` SHALL stream directly from the adapted
`pa.RecordBatchReader` without materializing the load. Partitioned appends
and every filtered `overwrite(...)` replacement SHALL materialize the
batches into a `pa.Table` first. Every write path SHALL adapt the
`ExtractResult` through the core contract helpers so the output satisfies
`spec.schema` (SPEC 5.1, 5.2).

#### Scenario: Unpartitioned append streams

- **WHEN** `write_mode="append"` runs against a table with no partitioning
- **THEN** the load streams from the record-batch reader without materializing a table

#### Scenario: Partitioned append materializes first

- **WHEN** `write_mode="append"` runs against a partitioned table
- **THEN** the load's batches are materialized into one table before the append

### Requirement: Catalogs load from caller configuration

The writer SHALL load its catalog through pyiceberg's catalog loader with
caller-supplied configuration — a config dict and/or pyiceberg's own
environment resolution — so identical code targets Databricks Unity Catalog,
AWS Glue Iceberg REST, local Lakekeeper, and the Glue Data Catalog. Catalog
name, configuration, table identifier, and overwrite filter SHALL come only
from function arguments.

#### Scenario: One writer, several catalog backends

- **WHEN** the writer is called with a config dict for a REST catalog, a Glue catalog, or an environment-only deployment with no dict
- **THEN** the same write code loads the catalog through pyiceberg's resolution and writes the table

#### Scenario: Settings are explicit arguments

- **WHEN** the writer is called without its `table` argument
- **THEN** it raises an error naming the missing argument

### Requirement: The optional extra gates the Iceberg SDK

The `balt.writers` package initializer SHALL stay importable without the
`iceberg` extra: it must not import pyiceberg, which is loaded only when the
Iceberg writer submodule is used, behind the optional `iceberg` extra
(`balt-etl[iceberg]`).

#### Scenario: Importing the package without the extra succeeds

- **WHEN** `balt.writers` is imported without the `iceberg` extra installed
- **THEN** no Iceberg SDK is imported and no error is raised