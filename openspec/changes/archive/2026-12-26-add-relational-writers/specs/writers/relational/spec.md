# writers/relational Delta Spec

## Purpose

Defines the shared behavior contract for loading balt streams into
relational and embedded databases (SQLite, DuckDB, PostgreSQL, MySQL,
SQL Server) so every destination honors the same write-mode, empty-load,
and atomicity semantics as the lakehouse writers.

## ADDED Requirements

### Requirement: Write modes map onto native database operations

Each writer SHALL implement `StreamSpec.write_mode` as follows: `append`
inserts rows; `overwrite_partition` deletes rows matching an explicit
predicate, or matching the load's distinct partition values when no
predicate is given, before inserting; with `partition_by` declared the
delete is restricted to those partition values; without `partition_by` the
delete replaces the whole table; `merge` upserts rows keyed on
`spec.primary_key` using the destination's native upsert.

#### Scenario: Partitioned overwrite touches only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"`
- **THEN** only rows with that partition value are deleted before the new rows are inserted

#### Scenario: Merge upserts on the primary key

- **WHEN** loading rows where some primary keys exist and others are new with `write_mode="merge"`
- **THEN** existing rows are updated and new rows are inserted, with no duplicates

### Requirement: The target table is created from the declared schema

A writer SHALL create a missing target table from `StreamSpec.schema` with
a declared Arrow-to-SQL type mapping and MUST NOT infer or add columns
from the loaded data. A column present in the data but absent from the
schema is never written; a declared column the existing table lacks causes
the database error to surface.

#### Scenario: Fresh destination gets the declared schema

- **WHEN** writing to a target table that does not exist
- **THEN** the table is created with exactly the columns and types derived from `StreamSpec.schema`

#### Scenario: Data never drives the schema

- **WHEN** loaded rows would produce values outside the declared columns
- **THEN** the table structure remains exactly the declared schema

### Requirement: Empty loads follow the data-plane empty-load rules

The empty-load rules of section 4.4 apply unchanged: an empty load into a
stream with `partition_by` declared and no explicit predicate MUST be a
no-op; an explicit predicate with an empty load MUST delete the matching
rows; `overwrite_partition` on an unpartitioned stream replaces the whole
table; `append` and `merge` with an empty load perform no deletes.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no predicate
- **THEN** no rows are deleted and no error is raised

#### Scenario: Empty load with explicit predicate clears matching rows

- **WHEN** an empty load runs with an explicit overwrite predicate
- **THEN** rows matching the predicate are deleted and nothing is inserted

### Requirement: Each load is atomic

Deletes and inserts belonging to one load SHALL commit together or not at
all: a failure mid-load MUST roll back so the target never contains
partially written rows.

#### Scenario: Failed load leaves the target unchanged

- **WHEN** an error occurs after the delete but before all inserts commit
- **THEN** the target table still contains exactly the rows it held before the load

### Requirement: Drivers load lazily and settings come from arguments

Database drivers MUST be imported lazily (inside the write call) behind
their optional extra — SQLite requires no extra — so importing
`balt.writers` never pulls a database driver. Connection settings SHALL
come only from function arguments; writers MUST NOT hardcode credentials
or read unrelated ambient configuration.

#### Scenario: Importing the package without extras succeeds

- **WHEN** `balt.writers` is imported without any database extra installed
- **THEN** no database driver is imported and no error is raised

#### Scenario: Connection settings are explicit

- **WHEN** a writer is called without its connection argument
- **THEN** it raises an error naming the missing argument
