# connectors/zendesk Delta Spec

## Purpose

Extract fixed-schema, window-bounded ticket and user streams from
Zendesk's cursor-based Incremental Exports API so balt pipelines can load
support data into Iceberg, Delta, or flat files under the same
projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: the export's `start_time` SHALL be derived only from
`window.start`, each record's `updated_at` SHALL be re-checked against
the half-open interval `[start, end)` during batch construction, and
pagination SHALL stop at the first record whose `updated_at` reaches
`window.end`. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against tickets updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the tickets updated at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** a record's `updated_at` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Pagination stops at the window end

- **WHEN** a page contains records updated at and beyond `window.end`
- **THEN** those records are not emitted and no further pages are requested

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records updated inside that historical window

### Requirement: Cursor pagination covers the entire window

The connector SHALL paginate each export with the `after_cursor` value
from the previous response until the API reports `end_of_stream: true`,
so records beyond the first page are still emitted; pages SHALL NOT be
re-fetched from `start_time` once a cursor has been issued.

#### Scenario: Window spanning multiple cursor pages

- **WHEN** a window matches more records than one cursor page returns
- **THEN** extraction follows every cursor until `end_of_stream` and emits all matching records

#### Scenario: Stream ends when the API reports end of stream

- **WHEN** a response sets `end_of_stream: true`
- **THEN** extraction stops paginating without requesting another page

### Requirement: The stream set is fixed and schema-declared

The connector SHALL expose exactly two streams, `tickets` and `users`,
whose columns are declared as module-level `StreamSpec` constants; it
MUST NOT introspect the Zendesk instance to discover streams or fields. An
extract with any other stream name SHALL raise an error listing the two
declared stream names.

#### Scenario: No instance introspection

- **WHEN** the connector is constructed against a Zendesk instance
- **THEN** `streams()` returns exactly the declared `tickets` and `users` specs without contacting the API

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `tickets` or `users`
- **THEN** the connector raises an error listing `tickets` and `users`

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by
`StreamSpec.schema` for the stream. Response fields that are not declared
MUST NOT appear in the output, and a declared field absent from a
successful response SHALL raise an error identifying the stream and the
field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response raises with zero batches

- **WHEN** a declared field is absent from every record of a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Configuration comes from arguments or environment

The instance base URL, API user email, and API token SHALL come from
constructor arguments or the `BALT_ZENDESK_BASE_URL`,
`BALT_ZENDESK_EMAIL`, and `BALT_ZENDESK_API_TOKEN` environment variables;
the connector MUST NOT hardcode credentials or a tenant host. Missing
configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and all `BALT_ZENDESK_*` variables are set
- **THEN** extraction authenticates using those values against the configured instance

#### Scenario: Constructor overrides environment

- **WHEN** credentials are passed to the constructor while the environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no base URL, email, or API token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window contains no record updates — including a window whose
export page holds only records outside it — extraction SHALL complete
successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no record updates
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL deduplicate records by `id` and emit them ordered by
`updated_at` ascending with `id` as the tie-breaker, so repeated
extraction of the same window against an unchanged source produces
identical batches even when pagination repeats or interleaves records.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Record repeated across pages is emitted once

- **WHEN** the same record id appears on two pages of the export
- **THEN** it is emitted exactly once

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected credentials as reported by the
API) and malformed JSON payloads SHALL raise an error that includes the
reported error context; no partial batches SHALL be emitted from a failed
page.

#### Scenario: Rejected credentials

- **WHEN** the API rejects the configured credentials
- **THEN** extraction raises an error including the reported failure context

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
