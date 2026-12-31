# writers/delta Delta Spec

## Purpose

Defines the behavior contract for loading balt streams into Delta Lake
tables through the delta-rs-backed writer: write-mode mapping onto native
operations, first-load table bootstrap, empty-load safety, NULL-safe
predicated overwrites, and verbatim storage-option forwarding.

## ADDED Requirements

### Requirement: Write modes map onto native Delta operations

Each write mode SHALL map onto delta-rs operations: `append` adds the
load's rows; `overwrite_partition` replaces rows matching an explicit
predicate, or a predicate derived from the load's distinct partition values
(the whole table when `partition_by` is empty); `merge` upserts rows keyed
on `spec.primary_key` with the destination's native merge. A derived
predicate MUST match partition values NULL-safely.

#### Scenario: Partitioned overwrite touches only the loaded partitions

- **WHEN** loading a window whose rows fall in partition `event_date = '2026-01-01'` with `write_mode="overwrite_partition"` and no predicate
- **THEN** rows of that partition are replaced while rows in every other partition remain

#### Scenario: Merge upserts on the primary key

- **WHEN** loading rows where some primary keys exist in the table and others are new with `write_mode="merge"`
- **THEN** existing rows are updated, new rows are inserted, and no key appears twice

#### Scenario: Derived predicates quote values safely

- **WHEN** a partition value contains characters that are special in SQL, such as an apostrophe
- **THEN** the derived predicate still matches exactly that partition's rows

### Requirement: The first load creates the table from the load

When no Delta table exists at the location, the first write SHALL create
it with the load's data, partitioned by `spec.partition_by` (or the
caller's `partition_by` argument). Writing the data IS the correct end
state for every write mode: the first load MUST NOT run deletes or merges.

#### Scenario: Fresh location gets the load partitioned per the spec

- **WHEN** writing to a location that holds no Delta table
- **THEN** a table is created containing exactly the load's rows, partitioned by the spec's partition columns

#### Scenario: First load of any mode does not delete or merge

- **WHEN** the first write to a fresh location uses `overwrite_partition` or `merge`
- **THEN** no rows are deleted or upserted away, and the written rows remain in the table

### Requirement: Empty loads follow the data-plane empty-load rules

The empty-load rules of section 4.4 apply: an empty `overwrite_partition`
load with `partition_by` declared and no explicit predicate MUST be a no-op
so unrelated partitions survive; an explicit predicate with an empty load
MUST still clear the rows it matches; an empty overwrite on an
unpartitioned table replaces the whole table; an empty `merge` load MUST
NOT change anything.

#### Scenario: Empty partitioned overwrite is a no-op

- **WHEN** an empty load runs with `partition_by` declared and no predicate
- **THEN** no rows are deleted, unrelated partitions are untouched, and no error is raised

#### Scenario: Empty load with explicit predicate clears matching rows

- **WHEN** an empty load runs with an explicit overwrite predicate
- **THEN** the rows matching the predicate are cleared and nothing is inserted

#### Scenario: Empty merge changes nothing

- **WHEN** an empty load runs with `write_mode="merge"`
- **THEN** the table's rows are unchanged and no error is raised

### Requirement: Storage options are forwarded verbatim

Every storage option passed by the caller SHALL be forwarded unchanged to
every delta-rs operation on the table — creation, append, overwrite, and
merge — including S3-compatible locking settings such as a conditional-put
locking provider, lock table, endpoint, and region overrides. Object-store
and locking configuration SHALL come only from arguments, never hardcoded.

#### Scenario: Locking settings reach every operation

- **WHEN** `storage_options` carries an S3-compatible locking provider and endpoint for an object store that requires them
- **THEN** the whole load runs against that store with those options intact, and no operation receives a rewritten or dropped option

### Requirement: The optional extra gates the Delta SDK

The `balt.writers` package initializer SHALL stay importable without the
`delta` extra: it must not import deltalake, which is loaded only when the
Delta writer submodule is used, behind the optional `delta` extra
(`balt-etl[delta]`).

#### Scenario: Importing the package without the extra succeeds

- **WHEN** `balt.writers` is imported without the `delta` extra installed
- **THEN** no Delta SDK is imported and no error is raised