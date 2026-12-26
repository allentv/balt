# connectors/azure-blob-storage Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from the Parquet, JSONL,
and CSV datasets stored in an Azure Blob container so balt pipelines can load
object-store data under the same projection, window, and failure obligations
as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive blob selection

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select every blob under the stream's prefix whose
`last_modified` falls in the half-open, tz-aware UTC interval
`[start, end)`. Windowing is blob-granular: a selected blob is read in full
and a skipped blob is never downloaded. The connector MUST NOT read
wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against blobs last modified at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the blobs modified at 10:00 and 11:59 are read and emitted

#### Scenario: Boundary blobs are decided by the half-open test

- **WHEN** a blob's `last_modified` equals the window start or the window end
- **THEN** the blob at the start is extracted and the blob at the end is not

#### Scenario: Prefix scopes the listing

- **WHEN** a stream declares a prefix and the container also holds blobs outside that prefix
- **THEN** only blobs under the prefix are ever considered for the window

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day against an unchanged container
- **THEN** the result contains exactly the blobs whose `last_modified` is inside that historical window

### Requirement: Declared file formats are parsed without whole-file Python materialization

Each stream SHALL declare exactly one file format from `parquet`, `jsonl`,
and `csv`, and the connector SHALL parse selected blobs with native
batch-wise readers rather than loading whole files into Python objects. A
blob whose bytes do not parse as its declared format SHALL raise an error
naming the stream and the blob.

#### Scenario: Each declared format yields records

- **WHEN** streams declare `parquet`, `jsonl`, and `csv` datasets whose blobs fall in the window
- **THEN** each stream emits records parsed from its declared format with the declared schema

#### Scenario: Malformed payload raises naming the blob

- **WHEN** a selected blob's bytes are not valid in its declared format
- **THEN** extraction raises an error naming the stream and the blob

#### Scenario: A blob's format mismatch raises rather than guessing

- **WHEN** a stream declares `csv` but a selected blob holds Parquet bytes
- **THEN** extraction raises an error naming the stream and the blob and never re-interprets the file

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding carrying a fixed
`StreamSpec`; the connector MUST NOT introspect files to discover or infer
streams or columns. Only declared columns SHALL be read, undeclared source
fields MUST NOT appear in the output, and a declared column absent from any
selected blob SHALL raise an error naming the stream, the column, and the
blob before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** selected blobs carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from the schema of any selected blob
- **THEN** extraction raises naming the stream, the column, and the blob, and zero batches are emitted

#### Scenario: Null cells in a present column are data

- **WHEN** a declared column exists in the file but is null for some rows
- **THEN** those rows are emitted with null values rather than raising

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Reserved blob provenance column

When the declared schema contains the reserved column
`blob_last_modified`, the connector SHALL populate it for every emitted
record from the blob's service-reported modification time as a tz-aware UTC
timestamp; file contents MUST NOT supply it. If the schema does not declare
it, no such column is emitted.

#### Scenario: Reserved column declared

- **WHEN** a stream's schema declares `blob_last_modified`
- **THEN** every emitted record carries the `last_modified` of the blob it came from

#### Scenario: Reserved column not declared

- **WHEN** a stream's schema does not declare `blob_last_modified`
- **THEN** emitted batches contain only the declared data columns

### Requirement: Configuration comes from arguments or environment

The account URL and container SHALL come from constructor arguments or the
`BALT_AZURE_BLOB_ACCOUNT_URL` and `BALT_AZURE_BLOB_CONTAINER` environment
variables, which have no defaults; the account key SHALL come from the
constructor or `BALT_AZURE_BLOB_ACCOUNT_KEY`, and a SAS token may instead
be embedded in the account URL. Configuration errors SHALL name the
offending environment variable.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and the required environment variables are set
- **THEN** extraction connects using those values

#### Scenario: Constructor overrides environment

- **WHEN** a container is passed to the constructor while `BALT_AZURE_BLOB_CONTAINER` is also set
- **THEN** the constructor container is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** `BALT_AZURE_BLOB_CONTAINER` is unset and no container argument is given
- **THEN** the raised error names `BALT_AZURE_BLOB_CONTAINER`

### Requirement: Zero-row windows yield a valid empty stream

When the window selects no blobs, or selected blobs contain no rows,
extraction SHALL complete successfully and yield a stream whose schema
equals `StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window that selects no blobs
- **THEN** extraction completes without error and yields zero batches with the declared schema

#### Scenario: Selected blobs hold no rows

- **WHEN** selected blobs parse successfully but contain no rows
- **THEN** extraction completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Selected blobs SHALL be ordered lexicographically by blob name, records
SHALL keep their in-file source order, and batches SHALL be emitted at a
fixed size of 10,000 rows, so repeated extraction of the same window
against an unchanged container produces identical batches in identical
order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged container
- **THEN** both runs emit the same batches in the same order

#### Scenario: Blob order is lexicographic regardless of listing order

- **WHEN** the service lists blobs in an order that differs from lexicographic name order
- **THEN** records are emitted in lexicographic blob-name order

#### Scenario: In-file record order is preserved

- **WHEN** a selected blob contains rows in a stable source order
- **THEN** those rows are emitted in that same order across reruns

### Requirement: Missing dependency and service failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[azure-blob-storage]`. Service failures during listing or
download SHALL raise an error that preserves the original failure, and a
missing container or blob SHALL be reported by name.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `azure-blob-storage` extra installed
- **THEN** the raised error names `balt-etl[azure-blob-storage]`

#### Scenario: Account unreachable

- **WHEN** extraction is attempted against an account URL that cannot be reached
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Missing container or blob is named

- **WHEN** the configured container does not exist, or a listed blob disappears before download
- **THEN** the raised error names the missing container or blob
