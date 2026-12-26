# connectors/ashby Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Ashby applications and
interview schedules from the Ashby public API so balt pipelines can load
hiring-funnel data into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and enforce the half-open interval `[start, end)` on each record's
`updatedAt` timestamp during batch construction. Because Ashby's list
endpoints expose no server-side filter on `updatedAt` (the
`createdAfter`/`createdBefore` params filter creation time only), the
connector SHALL page through the full result set and filter client-side,
never relying on `syncToken` state persisted between runs.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records with `updatedAt` at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the records at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** the API returns a record whose `updatedAt` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `cursor`/`nextCursor` pagination — re-sending the
same request body with the returned cursor — until `moreDataAvailable` is
`false`, so records beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every cursor and emits all matching records

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for each stream. Response fields that are not declared MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise an
error identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** Ashby returns additional fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record of a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `archived_at`) is present in the response structure but absent from some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor argument or the
`BALT_ASHBY_API_KEY` environment variable, the base URL from a constructor
argument or `BALT_ASHBY_BASE_URL` (defaulting to `https://api.ashbyhq.com`),
and the connector MUST NOT hardcode credentials. Missing required
configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a key and `BALT_ASHBY_API_KEY` is set
- **THEN** extraction authenticates using HTTP Basic with the API key as the username and an empty password

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while `BALT_ASHBY_API_KEY` is also set
- **THEN** the constructor key is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no API key in arguments or environment
- **THEN** extraction raises an error naming `BALT_ASHBY_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records with `updatedAt` inside it
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Because the API's page order is not part of its contract, the connector SHALL
emit records ordered by `updatedAt` ascending with the record's `id` as the
tie-breaker so repeated extraction of the same window against an unchanged
source produces identical batches. Nested `interviewEvents` arrays SHALL be
serialized to their JSON column deterministically (sorted keys, fixed
separators).

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP failures (`401` missing key, `403` invalid/deactivated key or
`missing_endpoint_permission`), `success: false` responses carrying Ashby
`errors[]` messages (including `cursor_invalid`,
`next_cursor_expired`, and `sync_token_expired`), and malformed JSON
payloads SHALL raise an error that includes the status, endpoint, and
reported error messages; no partial batches SHALL be emitted from a failed
page.

#### Scenario: Rejected credentials

- **WHEN** the API responds 403 for a deactivated key
- **THEN** extraction raises an error including the status and Ashby's error message

#### Scenario: Failed page mid-pagination

- **WHEN** a later page returns `success: false`
- **THEN** extraction raises including the reported error and emits no batches

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
