# connectors/typeform Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Typeform form responses
from the Responses API so balt pipelines can load form submissions into
Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the responses endpoint as `since` (floored to the
second) and `until` (ceiled to the second), and enforce the half-open
interval `[start, end)` on each response's parsed `submitted_at` during
batch construction, because the API's `since`/`until` are inclusive at both
ends.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against responses submitted at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the responses at 10:00 and 11:59 are emitted

#### Scenario: Boundary responses are decided by the connector

- **WHEN** a response's `submitted_at` equals the window start or the window end
- **THEN** the response at the start is emitted and the response at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the responses inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL request `page_size=1000` with ascending
`submitted_at` sort and follow `after=<token of the last received response>`
cursors until a page returns fewer than `page_size` items, so responses
beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more responses than one page returns
- **THEN** extraction follows every cursor and emits all matching responses

#### Scenario: Short page ends pagination

- **WHEN** a successful page returns fewer items than `page_size`
- **THEN** extraction stops requesting pages and processes what it has

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for the configured form. Response fields that are not declared MUST NOT
appear in the output, and a declared field absent from a successful response
SHALL raise an error identifying the stream and the field before any batch
is emitted.

#### Scenario: Source gains a field

- **WHEN** Typeform returns additional response fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every response in a successful response payload
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `landed_at`) is absent from some responses
- **THEN** extraction succeeds and those responses emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The access token SHALL come from a constructor argument or the
`BALT_TYPEFORM_TOKEN` environment variable, and the stream-to-form mapping
SHALL be declared by the constructor; the connector MUST NOT hardcode
credentials. Missing configuration SHALL raise an error naming the missing
setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_TYPEFORM_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_TYPEFORM_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no responses, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no responses
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit responses ordered by `submitted_at` ascending with
`response_id` as the tie-breaker, deduplicated by `response_id`, so repeated
extraction of the same window against an unchanged source produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Response repeated across a page boundary is emitted once

- **WHEN** cursor paging returns the same response on two adjacent pages
- **THEN** the response appears exactly once in the emitted stream

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected tokens and unknown forms) and
malformed JSON payloads SHALL raise an error that includes the reported
status, message, or failure context; no partial batches SHALL be emitted
from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 for the access token
- **THEN** extraction raises an error including the status and message

#### Scenario: Unknown form

- **WHEN** the API responds with 404 for the configured form id
- **THEN** extraction raises an error including the status and message and naming the form

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
