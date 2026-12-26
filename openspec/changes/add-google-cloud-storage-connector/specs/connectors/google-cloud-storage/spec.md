# connectors/google-cloud-storage Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from datasets
(Parquet, JSONL, CSV) stored in a Google Cloud Storage bucket so balt
pipelines can load object-store data under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select exactly those blobs whose `updated` timestamp falls in
the half-open interval `[start, end)`, normalized to tz-aware UTC. A blob
whose `updated` timestamp cannot be determined SHALL be excluded from every
window. The connector MUST NOT read wall-clock time when deriving window
bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against blobs updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the blobs updated at 10:00 and 11:59 are downloaded and parsed

#### Scenario: Boundary blobs are decided by the window bounds

- **WHEN** a blob's `updated` timestamp equals the window start or the window end
- **THEN** the blob at the start is extracted and the blob at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day against an unchanged bucket
- **THEN** the result contains exactly the blobs updated inside that historical window

#### Scenario: Missing timestamp is excluded

- **WHEN** a listed blob carries no `updated` timestamp
- **THEN** the blob is skipped and no batch contains its records

### Requirement: Blob metadata defines window membership

Records within a selected blob SHALL be emitted whole: window membership
is decided by the blob's `updated` timestamp alone, never by in-record
time columns, so no record inside a selected blob is dropped or filtered.

#### Scenario: Records are emitted whole from a selected blob

- **WHEN** a selected blob contains records whose in-record timestamps fall outside the window
- **THEN** those records are still emitted

### Requirement: Blob selection is prefix, suffix, and window scoped

Each stream SHALL declare a format (`parquet`, `jsonl`, or `csv`), an
optional blob prefix composed under the configured base prefix, and an
optional name suffix defaulting to the format's conventional extension
(`.parquet`, `.jsonl`, `.csv`). Only blobs matching the composed prefix and
the suffix SHALL be considered, and only those also inside the window SHALL
be parsed. The format SHALL NOT be auto-detected from blob contents.

#### Scenario: Prefix scopes the listing

- **WHEN** a stream declares prefix `events/` under base prefix `datasets/`
- **THEN** only blobs whose names start with `datasets/events/` are considered

#### Scenario: Suffix filters non-dataset blobs

- **WHEN** a prefix contains `part-000.parquet` and a `_SUCCESS` marker blob
- **THEN** only `part-000.parquet` is downloaded and parsed

#### Scenario: Format is declared, never guessed

- **WHEN** a stream declares format `csv` over a blob holding Parquet bytes
- **THEN** extraction raises an error naming the blob and emits zero batches

### Requirement: Extraction order is deterministic lexicographic blob order

The connector SHALL list blobs with the service's lexicographic-by-name
ordering and process selected blobs strictly in that order, so repeated
extraction of the same window against an unchanged bucket produces identical
batches in identical order. A blob SHALL be emitted exactly once per
extraction regardless of listing pagination.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged bucket
- **THEN** both runs emit the same batches in the same order

#### Scenario: Lexicographic order across prefixes

- **WHEN** the window selects blobs `a/1.parquet`, `a/10.parquet`, and `b/2.parquet`
- **THEN** records are emitted in that blob-name order

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding (the `StreamSpec` plus format
and blob selection); the connector MUST NOT introspect bucket datasets to
discover streams or columns. Source columns that are not declared MUST NOT
appear in the output. Values SHALL be cast to the declared Arrow types,
with naive timestamps interpreted as UTC.

#### Scenario: Source gained columns leave the stream unchanged

- **WHEN** selected blobs carry columns not present in the declared schema
- **THEN** emitted batches carry only the declared columns in declared order

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Every selected blob must carry the declared columns

Every blob parsed SHALL contain every declared column; a blob missing a
declared column SHALL raise an error identifying the stream, the column,
and the blob before any batch is emitted, never NULL-filling the gap.

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a selected blob has no column matching a declared column
- **THEN** extraction raises naming the stream, the column, and the blob and zero batches are emitted

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no blobs, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window in which no blob's `updated` timestamp falls
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Configuration comes from arguments or environment

The bucket SHALL come from a constructor argument or the `BALT_GCS_BUCKET`
environment variable, with no default; the base prefix from a constructor
argument or `BALT_GCS_PREFIX` (default `""`); the project from a constructor
argument or `BALT_GCS_PROJECT`; and the credentials file path from a
constructor argument or `BALT_GCS_CREDENTIALS`, falling back to Application
Default Credentials when unset. Configuration errors SHALL name the
offending environment variable.

#### Scenario: Bucket provided via environment

- **WHEN** the connector is constructed without a bucket and `BALT_GCS_BUCKET` is set
- **THEN** extraction lists that bucket

#### Scenario: Constructor overrides environment

- **WHEN** a bucket is passed to the constructor while `BALT_GCS_BUCKET` is also set
- **THEN** the constructor bucket is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** no bucket is configured, or `BALT_GCS_CREDENTIALS` names a file that cannot be read
- **THEN** the raised error names `BALT_GCS_BUCKET` or `BALT_GCS_CREDENTIALS` respectively

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[google-cloud-storage]`. Listing, download, and credential
failures during extraction SHALL raise an error that preserves the original
failure for diagnosis, and a malformed or unparsable blob SHALL raise an
error naming the blob with zero batches emitted.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `google-cloud-storage` extra installed
- **THEN** the raised error names `balt-etl[google-cloud-storage]`

#### Scenario: Service unreachable

- **WHEN** extraction is attempted against an endpoint that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Malformed blob

- **WHEN** a selected blob cannot be parsed as its stream's declared format
- **THEN** extraction raises an error naming the blob and emits zero batches
