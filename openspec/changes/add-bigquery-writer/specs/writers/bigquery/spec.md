# writers/bigquery Delta Spec

## Purpose

Defines the behavior contract for loading balt streams into BigQuery
tables: write-mode mapping onto load and query jobs, table creation from
the declared schema, empty-load handling, job-level atomicity, and lazy
client loading with Application Default Credentials.

## ADDED Requirements

### Requirement: Write modes map onto BigQuery jobs

Each writer SHALL implement `StreamSpec.write_mode` as follows: `append`
loads rows with a write-append load job; `overwrite_partition` replaces
matched data before loading — a DML delete job for an explicit predicate,
truncate-load job(s) for the affected partitions when no predicate is
given, a whole-table truncate-load when `partition_by` is empty; `merge`
stages the rows with a load job and upserts on `spec.primary_key` with
one DML `MERGE` job.

#### Scenario: Partitioned overwrite replaces only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"` and no predicate
- **THEN** only that partition's rows are replaced before the new rows are loaded

#### Scenario: Merge upserts on the primary key

- **WHEN** loading rows where some primary keys exist and others are new with `write_mode="merge"`
- **THEN** existing rows are updated and new rows are inserted, with no duplicates

### Requirement: The target table is created from the declared schema

A writer SHALL create a missing target table from `StreamSpec.schema`
with a declared Arrow-to-BigQuery type mapping and partitioning derived
from `spec.partition_by`, and MUST NOT infer or add columns from the
loaded data. A column present in the data but absent from the schema is
never written; a declared column the existing table lacks causes the load
job's schema validation to fail and surface the error.

#### Scenario: Fresh destination gets the declared schema

- **WHEN** writing to a target table that does not exist
- **THEN** the table is created with exactly the columns, types, and partitioning derived from `StreamSpec.schema`

#### Scenario: Data never drives the schema

- **WHEN** loaded rows would produce values outside the declared columns
- **THEN** the table structure remains exactly the declared schema

### Requirement: Empty loads follow the data-plane empty-load rules

The empty-load rules of section 4.4 apply at job granularity: an empty
load into a stream with `partition_by` declared and no explicit predicate
MUST run no jobs; an explicit predicate with an empty load MUST still run
the delete job; `overwrite_partition` on an unpartitioned stream truncates
the whole table even when empty; `append` and `merge` with an empty load
run no data jobs.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no predicate
- **THEN** no job runs, no rows change, and no error is raised

#### Scenario: Empty load with explicit predicate clears matching rows

- **WHEN** an empty load runs with an explicit overwrite predicate
- **THEN** the delete job still runs and nothing is loaded

### Requirement: Data-changing jobs are atomic and ordered

Every BigQuery job that changes data SHALL apply atomically — it either
fully succeeds or leaves the target untouched. The writer SHALL run the
jobs of one load in order (delete before insert) and MUST NOT leave
partially written rows; a failure between jobs leaves the affected
partitions unchanged or cleared, and re-running the load converges per
section 4.1.

#### Scenario: Failed load never leaves partial rows

- **WHEN** an error occurs after the delete job succeeds but before the load job completes
- **THEN** the affected partitions hold either the pre-load rows or none of the new rows, never a partially written set

#### Scenario: Jobs of one load are ordered

- **WHEN** a predicated overwrite runs a delete job and then a load job
- **THEN** the delete job completes successfully before the load job starts

### Requirement: The client loads lazily and settings come from arguments

`google-cloud-bigquery` MUST be imported lazily inside the write call
behind the existing `bigquery` extra, so importing `balt.writers` never
pulls it, and a missing extra raises an error naming `balt-etl[bigquery]`.
Project, table, and location SHALL come only from function arguments;
credentials MUST come from Application Default Credentials as with the
read connector and MUST NOT be hardcoded.

#### Scenario: Importing the package without the extra succeeds

- **WHEN** `balt.writers` is imported without the `bigquery` extra installed
- **THEN** no BigQuery client is imported and no error is raised

#### Scenario: Connection settings are explicit

- **WHEN** the writer is called without its `table` argument
- **THEN** it raises an error naming the missing argument
