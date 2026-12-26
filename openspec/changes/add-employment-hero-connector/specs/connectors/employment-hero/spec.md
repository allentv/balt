# connectors/employment-hero Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Employment Hero HR
API so balt pipelines can load employee and leave-request data into
Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and select records whose stream time field —
`updated_at` for `employees`, `created_at` for `leave_requests` — falls
in the half-open interval `[start, end)`. The connector MUST NOT read
wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Server-side filters are pre-filters only

A request MAY carry a server-side time filter (`updated_since` for
`employees`, `submitted_from`/`submitted_to` for `leave_requests`) that
may be widened beyond the window for safety, but every returned record
SHALL be re-checked against the exact half-open bounds client-side. The
pre-filter narrows traffic only; it MUST NOT decide membership.

#### Scenario: Wider pre-filter cannot leak records into the result

- **WHEN** the server-side filter is wider than the window and the server returns an out-of-window record
- **THEN** the client-side check drops that record

#### Scenario: Exclusive server semantics cannot lose boundary records

- **WHEN** the server's time filter would exclude a record whose time equals the window start
- **THEN** the widened pre-filter still returns it and the client-side check emits it

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `employees` and
`leave_requests` streams with their declared schemas; the connector MUST
NOT introspect the organisation to discover streams or columns. Only
declared columns SHALL be emitted; undeclared source fields MUST NOT
appear in output; a declared column absent from every record of a fetched
page SHALL raise naming the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `employees` or `leave_requests`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination is deterministic and terminates on documented conditions

Each stream SHALL be fetched with offset pagination
(`page_index`/`item_per_page`) regardless of the server's unspecified
record order, stopping when a page is empty or `page_index` exceeds the
response's `total_pages`. Records appearing on more than one page SHALL
be de-duplicated by `id`, and all windowed rows SHALL be sorted by
`(time field, id)` before fixed-size batches are emitted, so repeated
extraction of an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged organisation
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on the documented terminal condition

- **WHEN** a page comes back empty or `page_index` exceeds `total_pages`
- **THEN** extraction ends without requesting further pages

#### Scenario: A record duplicated across pages is emitted once

- **WHEN** offset drift makes the same record appear on two pages
- **THEN** the record is de-duplicated by `id` and emitted exactly once

### Requirement: Configuration comes from arguments or environment

The client id, client secret, refresh token, and organisation id SHALL
come from constructor arguments or the `BALT_EMPLOYMENT_HERO_CLIENT_ID`,
`BALT_EMPLOYMENT_HERO_CLIENT_SECRET`, `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN`,
and `BALT_EMPLOYMENT_HERO_ORGANISATION_ID` environment variables, with
constructor values taking precedence. Configuration errors SHALL name the
environment variable that would resolve the problem.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and the four `BALT_EMPLOYMENT_HERO_*` variables are set
- **THEN** extraction runs against that organisation

#### Scenario: Constructor overrides environment

- **WHEN** a refresh token is passed to the constructor while `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no organisation id is available from arguments or environment
- **THEN** the raised error names `BALT_EMPLOYMENT_HERO_ORGANISATION_ID`

### Requirement: Authentication uses the refresh-token grant

At the start of each extraction the connector SHALL exchange the
configured refresh token for an access token at the Employment Hero
token endpoint and SHALL send it as `Authorization: Bearer` on every
data request. A token response lacking an access token SHALL raise
before any data request is made, and the token's expiry MUST NOT be
compared against wall-clock time.

#### Scenario: Token request precedes data requests

- **WHEN** extraction starts with configured credentials
- **THEN** a refresh-token grant request is made before any data request

#### Scenario: Token response without access token raises

- **WHEN** the token endpoint returns a successful response with no access token
- **THEN** extraction raises naming the token endpoint and emits zero batches

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status, including the API's error body when present; rate-limit
responses (HTTP 429) SHALL be reported the same way. Connection failures
SHALL raise a chained `ConnectionError` preserving the original failure.
The connector MUST NOT retry in-process. A response missing the expected
`data.items` envelope SHALL raise before any batch is emitted.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error identifies the endpoint and status and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the API host
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response envelope

- **WHEN** a data endpoint returns a body without the expected `data.items` structure
- **THEN** extraction raises naming the endpoint and emits zero batches
