# writers/snowflake Delta Spec

## Purpose

Defines the behavior contract for loading balt streams into Snowflake
tables: write-mode mapping onto Snowflake SQL, table creation from the
declared schema, empty-load handling, transactional atomicity, and lazy
driver loading behind the optional extra.

## ADDED Requirements

### Requirement: Write modes map onto native Snowflake operations

Each writer SHALL implement `StreamSpec.write_mode` as follows: `append`
inserts rows in paged multi-row statements; `overwrite_partition` deletes
rows matching an explicit predicate, or the load's distinct partition
values when no predicate is given (the whole table when `partition_by` is
empty), before inserting; `merge` upserts rows keyed on
`spec.primary_key` using Snowflake's native `MERGE INTO`.

#### Scenario: Partitioned overwrite touches only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"`
- **THEN** only rows with that partition value are deleted before the new rows are inserted

#### Scenario: Merge upserts on the primary key

- **WHEN** loading rows where some primary keys exist and others are new with `write_mode="merge"`
- **THEN** existing rows are updated and new rows are inserted, with no duplicates

### Requirement: The target table is created from the declared schema

A writer SHALL create a missing target table from `StreamSpec.schema`
with a declared Arrow-to-Snowflake type mapping and MUST NOT infer or add
columns from the loaded data. A column present in the data but absent
from the schema is never written; a declared column the existing table
lacks causes the Snowflake error to surface.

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
table; `append` and `merge` with an empty load perform no deletes or
inserts.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no predicate
- **THEN** no rows are deleted and no error is raised

#### Scenario: Empty load with explicit predicate clears matching rows

- **WHEN** an empty load runs with an explicit overwrite predicate
- **THEN** rows matching the predicate are deleted and nothing is inserted

### Requirement: Each load is atomic

Deletes and inserts belonging to one load SHALL commit together or not at
all: they run in a single Snowflake transaction, and a failure mid-load
MUST roll back so the target never contains partially written rows.

#### Scenario: Failed load leaves the target unchanged

- **WHEN** an error occurs after the delete but before the inserts commit
- **THEN** the target table still contains exactly the rows it held before the load

### Requirement: The driver loads lazily and settings come from arguments

`snowflake-connector-python` MUST be imported lazily inside the write
call behind the existing `snowflake` extra, so importing `balt.writers`
never pulls it, and a missing extra raises an error naming
`balt-etl[snowflake]`. Connection settings SHALL come only from function
arguments; credentials MUST NOT be hardcoded or read from ambient
configuration.

#### Scenario: Importing the package without the extra succeeds

- **WHEN** `balt.writers` is imported without the `snowflake` extra installed
- **THEN** no Snowflake driver is imported and no error is raised

#### Scenario: Connection settings are explicit

- **WHEN** the writer is called without its `account` argument
- **THEN** it raises an error naming the missing argument
