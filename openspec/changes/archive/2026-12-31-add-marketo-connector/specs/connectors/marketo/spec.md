# connectors/marketo Delta Spec

## Purpose

Extract fixed-schema, window-bounded activity and lead streams from Marketo
Engage through the asynchronous Bulk Extract job lifecycle so balt pipelines
can load marketing data into Iceberg, Delta, or flat files under the same
projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: server-side export filters SHALL be built only from the window
(second-precision floor of `start` and ceil of `end` so the server can only
over-select), and the half-open interval `[start, end)` SHALL be re-enforced
on each record's parsed timestamp during batch construction. The connector
MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records dated 09:59, 10:00, 11:59, and 12:00
- **THEN** only the records at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** a record's timestamp equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Wide windows are covered by bounded sub-window jobs

Because a single export job's date-range filter is limited to 31 days, a
window wider than that limit SHALL be split into sequential sub-window jobs
whose server-side ranges cover the whole window without gaps. Records
returned by more than one sub-window job SHALL be deduplicated by the
stream's primary key so no record is emitted twice.

#### Scenario: Window wider than 31 days is fully extracted

- **WHEN** extracting a 90-day window
- **THEN** the connector runs the sub-window jobs needed to cover all 90 days and every in-window record is emitted exactly once

#### Scenario: Record on a sub-window boundary is not duplicated

- **WHEN** a record's timestamp falls exactly on the boundary between two sub-window jobs
- **THEN** it appears in the extracted stream only once

### Requirement: Extraction follows the asynchronous export job lifecycle

Extraction SHALL drive the Bulk Extract lifecycle end to end for each
sub-window: create the export job, enqueue it, poll the job status until the
API reports `Completed`, then download the export file. A job that the API
reports as `Failed`, or that does not complete within the job timeout,
SHALL raise an error and emit zero batches; the enqueue step MUST NOT be
skipped.

#### Scenario: Completed job yields the export file

- **WHEN** a created job reaches status `Completed`
- **THEN** the connector downloads that job's file and emits its records

#### Scenario: Failed job raises with zero batches

- **WHEN** the polled job status reports `Failed`
- **THEN** extraction raises an actionable error naming the export job and zero batches are emitted

#### Scenario: Job exceeding the timeout raises

- **WHEN** a job has not completed within the configured job timeout
- **THEN** extraction raises an error identifying the stalled export job and zero batches are emitted

### Requirement: The stream set is fixed and schema-declared

The connector SHALL expose exactly two streams, `activities` and `leads`,
whose columns are declared as module-level `StreamSpec` constants; it MUST
not introspect the Marketo instance to discover streams or columns. An
extract with any other stream name SHALL raise an error listing the two
declared stream names.

#### Scenario: No instance introspection

- **WHEN** the connector is constructed against a Marketo instance
- **THEN** `streams()` returns exactly the declared `activities` and `leads` specs without contacting the API

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `activities` or `leads`
- **THEN** the connector raises an error listing `activities` and `leads`

### Requirement: Projection is driven by the declared schema

The connector SHALL request exactly the source fields the declared columns
need and SHALL emit exactly the fields declared by `StreamSpec.schema` for
the stream. Export-file columns that are not declared MUST NOT appear in the
output, and a declared column absent from the downloaded file's header SHALL
raise an error naming the stream and the column before any batch is
emitted.

#### Scenario: Source gains a column

- **WHEN** the export file contains columns beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared column missing from the file raises with zero batches

- **WHEN** a declared column is absent from the downloaded export file's header
- **THEN** extraction raises an error naming the stream and the column and zero batches are emitted

### Requirement: Configuration comes from arguments or environment

The instance base URL and access token SHALL come from constructor
arguments or the `BALT_MARKETO_BASE_URL` and `BALT_MARKETO_ACCESS_TOKEN`
environment variables; the connector MUST NOT hardcode credentials or
acquire OAuth tokens itself. Missing configuration SHALL raise an error
naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both `BALT_MARKETO_*` variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** credentials are passed to the constructor while the environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no base URL or access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records — including an empty window whose export
file has no data rows — extraction SHALL complete successfully and yield
zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records and the export file holds only a header
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by the stream's window date field
ascending with the primary key as the tie-breaker, so repeated extraction of
the same window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected credentials), a job status the API
marks `Failed`, download failures, and malformed JSON or CSV payloads SHALL
raise an error that includes the reported error code or failure context; no
partial batches SHALL be emitted from a failed extraction.

#### Scenario: Rejected credentials

- **WHEN** the API rejects the access token
- **THEN** extraction raises an error that includes the reported failure context

#### Scenario: Malformed payload

- **WHEN** a successful response contains a body that is not the expected JSON or CSV shape
- **THEN** extraction raises an error describing the parse failure and zero batches are emitted

#### Scenario: Job failure is reported by the status endpoint

- **WHEN** the status endpoint reports a job the API could not complete
- **THEN** extraction raises an error naming the export job and emits zero batches
