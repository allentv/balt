# connectors/intercom Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Intercom conversations from
the Intercom REST API so balt pipelines can load support conversation
activity into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, express them as `updated_at >= start` and `updated_at < end`
search filters (UNIX seconds), and enforce the half-open interval
`[start, end)` on each conversation's `updated_at` during batch construction,
regardless of the API's boundary semantics.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against conversations updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the conversations updated at 10:00 and 11:59 are emitted

#### Scenario: Boundary conversations are decided by the connector

- **WHEN** the API returns a conversation whose `updated_at` equals the window start or the window end
- **THEN** the conversation at the start is emitted and the conversation at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the conversations updated inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `pages.next.starting_after` cursors until the
response omits the next cursor or every remaining conversation is outside
the window, so conversations beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more conversations than one page returns
- **THEN** extraction follows every cursor and emits all matching conversations

#### Scenario: Early stop at the window end

- **WHEN** a fetched page contains its first conversation with `updated_at` at or after the window end
- **THEN** extraction emits the in-window conversations from earlier pages and requests no further pages

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** Intercom returns additional conversation fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every conversation in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `title`) is present in the response structure but absent from some conversations
- **THEN** extraction succeeds and those conversations emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The access token SHALL come from a constructor argument or the
`BALT_INTERCOM_ACCESS_TOKEN` environment variable, and the API base URL
SHALL come from a constructor argument or `BALT_INTERCOM_BASE_URL` (default
`https://api.intercom.io`); the connector MUST NOT hardcode credentials.
Missing configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_INTERCOM_ACCESS_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_INTERCOM_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name the connector does not provide
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no conversations, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no conversations updated in it
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit conversations ordered by `updated_at` ascending
with `id` as the tie-break, and SHALL emit a conversation at most once per
extraction even when pages overlap, so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Equal timestamps stay ordered

- **WHEN** two conversations in the window share the same `updated_at`
- **THEN** they are emitted in ascending `id` order in every run

### Requirement: API failures raise actionable errors

Non-2xx responses — including 400 search rejections (`invalid_query`,
`invalid_field`), 401 unauthorized access tokens, and 403
`api_plan_restricted` — transport-level failures, and malformed JSON
payloads SHALL raise an error that includes the HTTP status and the
reported Intercom error code or message where present; no partial batches
SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 and an `unauthorized` error code
- **THEN** extraction raises an error including the status and the error code

#### Scenario: Invalid search rejected

- **WHEN** the API responds with 400 and an `invalid_query` error code
- **THEN** extraction raises an error including the status and the error code

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
