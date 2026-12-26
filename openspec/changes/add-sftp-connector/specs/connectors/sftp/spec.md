# connectors/sftp Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from parquet, JSONL, and
CSV datasets on an SFTP server so balt pipelines can load file drops into
Iceberg, Delta, or flat files under the same projection, window, and failure
obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive file selection

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select files whose modification time (`st_mtime`, normalized to
tz-aware UTC) falls in the half-open interval `[start, end)`. Selected files
SHALL be read in full; the connector MUST NOT read wall-clock time when
deriving window bounds. A listed entry lacking a modification time SHALL
raise an error naming the path before any batch is emitted.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against files with mtimes 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 files are read and emitted

#### Scenario: Boundary files are decided by mtime

- **WHEN** a file's mtime equals the window start or the window end
- **THEN** the file at the start is included and the file at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the files inside that historical window

### Requirement: Streams are caller-declared directory bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec`, a remote
directory, a filename pattern, and a `format` of `parquet`, `jsonl`, or
`csv`; the connector MUST NOT introspect the server to discover streams or
columns. Only regular files in the bound directory whose basename matches the
pattern SHALL be considered; directories SHALL be skipped.

#### Scenario: Pattern scopes the file set

- **WHEN** the directory holds matching and non-matching files
- **THEN** only matching regular files are read and directories are skipped

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by the declared schema

Each file SHALL be parsed per its format and projected onto exactly the
declared columns; source columns not declared MUST NOT appear in the output.
A declared column absent from any in-window file — a parquet file schema, a
CSV header, or a JSONL record — SHALL raise an error identifying the stream
and the missing column before any batch is emitted. Explicit null values in
a present declared column SHALL be emitted as nulls.

#### Scenario: Source gained columns leave the stream unchanged

- **WHEN** in-window files carry columns not present in the declared schema
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from an in-window file
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Null values are preserved

- **WHEN** a present declared column holds a null value in an in-window record
- **THEN** the record is emitted with that column as null

### Requirement: Malformed files raise before any batch is emitted

A file that cannot be parsed as its declared format SHALL raise an error
naming the file path, chained to the underlying failure, before any batch is
emitted. The declared `format` SHALL be validated against the supported set
at construction time.

#### Scenario: Malformed JSONL line

- **WHEN** an in-window JSONL file contains a line that is not a JSON object
- **THEN** extraction raises naming the file path and zero batches are emitted

#### Scenario: Unsupported format rejected at construction

- **WHEN** a stream declares a format outside `parquet`, `jsonl`, `csv`
- **THEN** the constructor raises naming the stream and the invalid format

### Requirement: Configuration comes from arguments or environment

Connection configuration SHALL come from constructor arguments or the
environment variables `BALT_SFTP_HOST`, `BALT_SFTP_PORT`,
`BALT_SFTP_USERNAME`, `BALT_SFTP_PASSWORD`, `BALT_SFTP_PRIVATE_KEY`,
`BALT_SFTP_PRIVATE_KEY_PASSPHRASE`, and `BALT_SFTP_KNOWN_HOSTS`, with
constructor arguments taking precedence. Configuration errors SHALL name the
environment variable involved, and credentials SHALL NOT be hardcoded.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and the `BALT_SFTP_*` variables are set
- **THEN** extraction connects using those values

#### Scenario: Constructor overrides environment

- **WHEN** a host is passed to the constructor while `BALT_SFTP_HOST` is also set
- **THEN** the constructor host is used

#### Scenario: Missing required configuration names the environment variable

- **WHEN** no host is configured
- **THEN** the raised error names `BALT_SFTP_HOST`

#### Scenario: Unreadable key file names the environment variable

- **WHEN** `BALT_SFTP_PRIVATE_KEY` names a path that cannot be read
- **THEN** the raised error names `BALT_SFTP_PRIVATE_KEY`

### Requirement: Authentication is verified and read-only

Authentication SHALL use a password, a private key file (optionally
passphrase-protected), or an SSH agent — never embedded credentials in code.
Server host keys SHALL be verified against known-hosts data; unknown or
changed host keys SHALL refuse the connection rather than being accepted
blindly. Extraction SHALL be strictly read-only over the SFTP surface.

#### Scenario: Unknown host key refuses connection

- **WHEN** the server's host key is not present in known-hosts data
- **THEN** extraction raises an error chained to the host-key failure and names `BALT_SFTP_KNOWN_HOSTS`

#### Scenario: Password authentication

- **WHEN** `BALT_SFTP_PASSWORD` is configured
- **THEN** the connection authenticates with that password and no remote writes occur

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no files, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching files
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL sort selected files lexicographically by full path and
emit records in file order, so repeated extraction of the same window against
an unchanged server produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged server
- **THEN** both runs emit the same batches in the same order

#### Scenario: Listing order does not affect output

- **WHEN** the server returns directory entries in different orders across runs
- **THEN** both runs emit batches ordered lexicographically by path

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[sftp]`. Connection and file-transfer failures during
extraction SHALL raise a `ConnectionError` whose message preserves the
original failure for diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `sftp` extra installed
- **THEN** the raised error names `balt-etl[sftp]`

#### Scenario: Server unreachable

- **WHEN** extraction is attempted against a host that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Transfer failure mid-extract

- **WHEN** the SFTP session fails while reading a file
- **THEN** extraction raises a `ConnectionError` that includes the original error and emits zero batches
