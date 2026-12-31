# connectors/convertkit Delta Spec

## Purpose

Extract fixed-schema, window-bounded `subscribers` and `campaigns` streams
from the Kit (ConvertKit) API v4 so balt pipelines can load creator-account
marketing data into Iceberg, Delta, or flat files under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: request filters SHALL be derived from `window.start`/`window.end`,
every returned record SHALL be re-checked against the half-open interval
`[start, end)` on the stream's window timestamp (`created_at` for both
streams), and the connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records
  timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary is decided by the connector, not the API filter

- **WHEN** the API's date-granularity `created_after`/`created_before`
  filter returns a record whose `created_at` equals the window start or the
  window end
- **THEN** the record at the start is emitted and the record at the end is
  not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical
  window

### Requirement: Pagination covers the entire window

The connector SHALL follow the API's cursor pagination
(`pagination.has_next_page` / `pagination.end_cursor` as the next `after`
parameter) until the API reports no further page, so records beyond the
first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every cursor and emits all matching records

#### Scenario: Paging stops at the last page

- **WHEN** the API reports `has_next_page` false
- **THEN** extraction stops without issuing further requests

### Requirement: Streams are fixed and declared up front

The connector SHALL expose exactly the streams `subscribers` and
`campaigns`, declared as module-level fixed schemas before any extraction;
it MUST NOT introspect the API to discover streams or columns. Extracting a
stream name that is not declared SHALL raise an error listing the declared
stream names.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Streams require no caller bindings

- **WHEN** the connector is constructed with only API credentials
- **THEN** `streams()` returns the declared `subscribers` and `campaigns`
  specs without contacting the API

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by each
`StreamSpec.schema`, parsing timestamps as tz-aware UTC. Response fields
that are not declared MUST NOT appear in the output, and a declared field
absent from every record of a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful
  response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `first_name`) is present in
  the response structure but null or absent on some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor `api_key` argument or the
`BALT_CONVERTKIT_API_KEY` environment variable, and SHALL be sent in the
`X-Kit-Api-Key` header; the connector MUST NOT hardcode credentials or
place the key in URLs. Missing configuration SHALL raise an error naming
the missing setting, and configuration rejected by the API SHALL surface
with the API's reported status and error.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without `api_key` and
  `BALT_CONVERTKIT_API_KEY` is set
- **THEN** extraction authenticates using that value in the
  `X-Kit-Api-Key` header

#### Scenario: Constructor overrides environment

- **WHEN** `api_key` is passed to the constructor while
  `BALT_CONVERTKIT_API_KEY` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no key in arguments or environment
- **THEN** extraction raises an error naming `BALT_CONVERTKIT_API_KEY`

#### Scenario: Invalid or unauthorized key

- **WHEN** the API rejects the request with an authentication or
  authorization failure
- **THEN** extraction raises an error including the HTTP status and the
  API's error body

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no subscribers or campaigns
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged account SHALL
produce identical batches in the same order, because records SHALL be
emitted ordered by ascending `created_at` and then ascending `id` within
equal timestamps, regardless of API page arrival order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

#### Scenario: Page arrival order does not leak into the stream

- **WHEN** API pages arrive in an order inconsistent with `created_at`
- **THEN** emitted records are still ordered by `(created_at, id)`
  ascending

### Requirement: API failures raise actionable errors

Non-2xx responses, malformed JSON payloads, and responses missing the
expected record list SHALL raise an error that includes the HTTP status,
endpoint, or parse context needed for diagnosis; no partial batches SHALL
be emitted from a failed extract.

#### Scenario: Server error

- **WHEN** the API responds with a 5xx status
- **THEN** extraction raises an error including the status and a body
  snippet, and emits zero batches

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  object
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
