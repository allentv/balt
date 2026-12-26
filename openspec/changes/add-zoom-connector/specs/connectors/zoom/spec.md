# connectors/zoom Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Zoom users, meetings, and
cloud recordings from the Zoom REST API so balt pipelines can load account
activity into Iceberg, Delta, or flat files under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and enforce the half-open interval `[start, end)` on the stream's
time column: `created_at` for `users` and `meetings`, `recording_start` for
`recordings`. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the records at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** the API returns a record whose time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Window wider than the recordings date-range limit

- **WHEN** extracting a recordings window spanning more than one month
- **THEN** the connector issues non-overlapping `from`/`to` day ranges derived from the window that jointly cover it, enforces the exact half-open boundary client-side regardless of the API's date inclusiveness, and emits every matching recording exactly once

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow every `next_page_token` the API returns — at the
documented maximum page size — for each endpoint it calls, so records
beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every page and emits all matching records

### Requirement: Meetings and recordings enumerate the account's users

Because the meetings and recordings endpoints are per-user, the connector
SHALL first enumerate the account's users via `GET /users` (following
pagination) and then query each user's endpoint, so records for every active
user are considered.

#### Scenario: Records from multiple users

- **WHEN** the account has two users with in-window meetings
- **THEN** extraction emits meetings from both users

#### Scenario: A user with no matching records contributes nothing

- **WHEN** one user has no records in the window
- **THEN** extraction succeeds and that user contributes no rows

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for the configured stream, flattening nested objects (a meeting's
`recording_files`) into the declared columns. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from
every record of a successful response SHALL raise an error identifying the
stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** Zoom returns additional fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `agenda`) is present in the response structure but absent from some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The access token SHALL come from a constructor argument or the
`BALT_ZOOM_ACCESS_TOKEN` environment variable, and the connector MUST NOT
hardcode credentials. The connector SHALL authenticate requests with the
token as an OAuth bearer token and MUST NOT attempt to mint, refresh, or
store OAuth tokens itself. Missing configuration SHALL raise an error naming
the missing setting.

#### Scenario: Token provided via environment

- **WHEN** the connector is constructed without a token and `BALT_ZOOM_ACCESS_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_ZOOM_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming `BALT_ZOOM_ACCESS_TOKEN`

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by their window time ascending
with stable identity tie-breakers — `(created_at, id)` for `users`,
`(created_at, user_id, id)` for `meetings`, and
`(recording_start, uuid, recording_type, file_type)` for `recordings` — and
SHALL deduplicate flattened recording rows by that identity, so repeated
extraction of the same window against an unchanged source produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Overlapping date prefilters cannot duplicate rows

- **WHEN** adjacent recordings date ranges both surface the same recording
- **THEN** it is emitted exactly once

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, and malformed
JSON payloads SHALL raise an error that includes the HTTP status or parse
failure context; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** Zoom responds with 401 to an API request
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
