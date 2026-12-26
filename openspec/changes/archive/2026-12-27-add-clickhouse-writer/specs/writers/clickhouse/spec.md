# writers/clickhouse Delta Spec

## Purpose

Defines the behavior contract for loading balt streams into ClickHouse
tables: write-mode mapping onto native operations, engine-level merge
semantics stated honestly, table creation from the declared schema,
empty-load handling, statement-level atomicity, and lazy driver loading.

## ADDED Requirements

### Requirement: Write modes map onto native ClickHouse operations

Each writer SHALL implement `StreamSpec.write_mode` as follows: `append`
inserts rows; `overwrite_partition` with an explicit predicate deletes
matching rows via a synchronous mutation, without a predicate drops the
load's partitions (`DROP PARTITION`) or the whole table when
`partition_by` is empty, before inserting; `merge` upserts rows keyed on
`spec.primary_key` through a `ReplacingMergeTree` table ordered by that
key, deduplicating eventually.

#### Scenario: Partitioned overwrite touches only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"`
- **THEN** only rows with that partition value are dropped before the new rows are inserted

#### Scenario: Merge converges to one row per key

- **WHEN** a merge load inserts a row whose primary key already exists and ClickHouse completes its background merges
- **THEN** reading that key with `FINAL` returns exactly one row

### Requirement: The target table is created from the declared schema

A writer SHALL create a missing target table from `StreamSpec.schema`
with a declared Arrow-to-ClickHouse type mapping, with engine, order key,
and partitioning derived from the spec (`ReplacingMergeTree` and the
primary key exactly when `write_mode == "merge"`), and MUST NOT infer or
add columns from the loaded data. A column present in the data but absent
from the schema is never written; a declared column the existing table
lacks causes the insert to fail loudly.

#### Scenario: Fresh destination gets the declared schema

- **WHEN** writing to a target table that does not exist
- **THEN** the table is created with exactly the columns, types, engine, and partitioning derived from `StreamSpec.schema`

#### Scenario: Data never drives the schema

- **WHEN** loaded rows would produce values outside the declared columns
- **THEN** the table structure remains exactly the declared schema

### Requirement: Empty loads follow the data-plane empty-load rules

The empty-load rules of section 4.4 apply at statement granularity: an
empty load into a stream with `partition_by` declared and no explicit
predicate MUST be a no-op (no partition dropped); an explicit predicate
with an empty load MUST still run the delete mutation;
`overwrite_partition` on an unpartitioned stream truncates the whole
table even when empty; `append` and `merge` with an empty load insert
nothing.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no predicate
- **THEN** no partition is dropped, no rows change, and no error is raised

#### Scenario: Empty load with explicit predicate clears matching rows

- **WHEN** an empty load runs with an explicit overwrite predicate
- **THEN** the delete mutation still runs and nothing is inserted

### Requirement: Statements apply atomically and deletes finish before inserts

Each mutation and each insert SHALL apply atomically as one statement,
and the writer SHALL complete every delete synchronously before inserting
any new row. ClickHouse provides no cross-statement transaction on this
path: delete-then-insert is not atomic as a whole, so a failure between
them leaves the affected partitions cleared rather than partially
written, and re-running the load converges per section 4.1.

#### Scenario: Failed load never leaves partial rows

- **WHEN** an error occurs after the partition delete but before the insert completes
- **THEN** the affected partition holds either the pre-load rows or none of the new rows, never a partially written set

#### Scenario: Deletes complete before inserts

- **WHEN** an overwrite replaces rows matching a predicate
- **THEN** the delete mutation is fully applied before any new row is inserted

### Requirement: The driver loads lazily and settings come from arguments

`clickhouse-connect` MUST be imported lazily inside the write call
behind the existing `clickhouse` extra, so importing `balt.writers` never
pulls it, and a missing extra raises an error naming
`balt-etl[clickhouse]`. The DSN SHALL come only from the function
arguments; credentials MUST NOT be hardcoded or read from ambient
configuration.

#### Scenario: Importing the package without the extra succeeds

- **WHEN** `balt.writers` is imported without the `clickhouse` extra installed
- **THEN** no ClickHouse client is imported and no error is raised

#### Scenario: Connection settings are explicit

- **WHEN** the writer is called without its `dsn` argument
- **THEN** it raises an error naming the missing argument
