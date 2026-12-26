# connectors/safetyculture Specification

## Purpose

Extracts fixed-schema, window-bounded streams of SafetyCulture (Mitti)
inspection metadata from the inspections data feed so balt pipelines can load
inspection history into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to `GET /feed/inspections` as
`modified_after`/`modified_before` in RFC 3339 format, and enforce the
half-open interval `[start, end)` on each inspection's `modified_at`
timestamp during batch construction, regardless of the API's boundary
handling.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against inspections with `modified_at` at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the inspections at 10:00 and 11:59 are emitted

#### Scenario: Boundary inspections are decided by the connector

- **WHEN** the API returns an inspection whose `modified_at` equals the window start or the window end
- **THEN** the inspection at the start is emitted and the inspection at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the inspections inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `metadata.next_page` — requesting that path
exactly as returned, never constructing it — until `next_page` is `null`, so
inspections beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more inspections than one page returns
- **THEN** extraction follows every `next_page` path and emits all matching inspections

#### Scenario: Terminal page

- **WHEN** a response carries `next_page: null`
- **THEN** extraction stops without issuing a further request

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the feed returns additional inspection fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every inspection in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `score_percentage`) is present in the response structure but absent from some inspections
- **THEN** extraction succeeds and those inspections emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API token SHALL come from a constructor argument or the
`BALT_SAFETYCULTURE_API_TOKEN` environment variable, the base URL from a
constructor argument or `BALT_SAFETYCULTURE_BASE_URL` (defaulting to
`https://api.mitti.com`), and the connector MUST NOT hardcode credentials.
Missing configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_SAFETYCULTURE_API_TOKEN` is set
- **THEN** extraction authenticates using `Authorization: Bearer <token>`

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_SAFETYCULTURE_API_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming `BALT_SAFETYCULTURE_API_TOKEN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no inspections, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no inspections and the API returns an empty `data` array
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Because the feed's page order is not contractual, the connector SHALL emit
inspections ordered by `modified_at` ascending with `inspection_id` as the
tie-breaker so repeated extraction of the same window against an unchanged
source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP failures (including `401` invalid token and `429` rate limiting with
its `x-ratelimit-*` headers), API error payloads in the
`{"code", "message", "details"}` status shape, connection failures, and
malformed JSON payloads SHALL raise an error that includes the status,
endpoint, and reported message; no partial batches SHALL be emitted from a
failed page.

#### Scenario: Rejected token

- **WHEN** the API responds 401 for an invalid or expired token
- **THEN** extraction raises an error including the status and reported message

#### Scenario: Failed page mid-pagination

- **WHEN** a later `next_page` request returns an error status
- **THEN** extraction raises including the status and reported message and emits no batches

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected object with `metadata`/`data`
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
