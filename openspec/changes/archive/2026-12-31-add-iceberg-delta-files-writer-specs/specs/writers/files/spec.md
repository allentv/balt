# writers/files Delta Spec

## Purpose

Defines the behavior contract for the flat-file destinations — Parquet,
CSV, and JSONL — written from a balt stream: schema-validated conversion
before writing, partition layout, per-call replacement of flat outputs, and
value encoding on each format.

## ADDED Requirements

### Requirement: Every write converts and validates against the declared schema first

Each file writer SHALL convert the `ExtractResult` into a `pa.Table`
validated against `StreamSpec.schema` before touching the output, so the
file's columns and types are exactly the declared schema. A batch that
violates the declared schema MUST raise before the target file is replaced;
the data MUST NOT drive the file's schema.

#### Scenario: Fresh output matches the declared schema

- **WHEN** writing a load whose batches satisfy the declared schema
- **THEN** the resulting file's columns and types are exactly those in `StreamSpec.schema`

#### Scenario: Schema violation fails before replacing the file

- **WHEN** a batch's schema differs from the declared schema
- **THEN** the write raises an error naming the stream and the target file is left untouched

#### Scenario: Empty load still produces a valid file

- **WHEN** a zero-row load is written
- **THEN** the output is a valid file with the declared schema: a zero-row Parquet file, a header-only CSV, or an empty JSONL file

### Requirement: Parquet layout follows the partition columns

Parquet output SHALL be a single flat file when no partition columns
apply, and a hive-partitioned dataset of `column=value` directories when
they do. Partition columns default to `spec.partition_by`; the caller may
override them or pass an empty sequence to force a flat file. A `filesystem`
argument SHALL route output to the given filesystem, e.g. object storage.

#### Scenario: Flat file without partitions

- **WHEN** writing with no partition columns
- **THEN** one file exists at the target path containing the whole load

#### Scenario: Hive-partitioned dataset

- **WHEN** writing with partition columns
- **THEN** rows land under `column=value` directories that read back as one dataset with the full load

#### Scenario: Filesystem routes output

- **WHEN** a filesystem targeting object storage is passed with the target path
- **THEN** the file is written to that path on that filesystem instead of local disk

### Requirement: CSV output is a header CSV with ISO-8601 timestamps

CSV output SHALL be written with pyarrow as a single file with a header
row, and timestamp values SHALL be encoded as ISO-8601 text.

#### Scenario: Header and rows round-trip

- **WHEN** a load is written as CSV and read back
- **THEN** the header names the declared columns and the row count equals the load's row count

#### Scenario: Timestamps are ISO-8601

- **WHEN** a UTC timestamp column is written as CSV
- **THEN** its values are ISO-8601 text that parses back to the same instants

### Requirement: JSONL output encodes one object per line

JSONL output SHALL write one JSON object per line, serialized batch by
batch. Dates and times SHALL encode as ISO-8601 strings, decimals as
strings, and bytes as UTF-8 text with replacement characters for undecodable
input. A value with no defined encoding MUST raise an error naming its type
instead of being dropped.

#### Scenario: One object per line

- **WHEN** a load is written as JSONL and the file is read back line by line
- **THEN** each line parses as one JSON object and the line count equals the load's row count

#### Scenario: Unserializable values fail loudly

- **WHEN** a column holds a value with no defined JSON encoding
- **THEN** the write raises an error naming the offending type and no partial line for that row is written

### Requirement: Flat outputs are replaced per call, independent of write mode

Each call SHALL write the load as one complete artifact at the target
path, replacing whatever a previous call left at that path for flat
outputs. The file writers do NOT interpret `StreamSpec.write_mode`:
append, overwrite, and merge semantics belong to table destinations, and
rerunning the same window converges by rewriting the target.

#### Scenario: Rerun converges on flat outputs

- **WHEN** the same window is written twice to the same target path as flat Parquet, CSV, or JSONL
- **THEN** the file then holds exactly one copy of the load's rows

#### Scenario: write_mode is not interpreted

- **WHEN** a spec with `write_mode="merge"` is written to a flat file target
- **THEN** the file is still rewritten as one artifact of the current load, with no merge attempted