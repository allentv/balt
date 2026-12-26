# connectors/vercel Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Vercel REST API so
balt pipelines can load deployment and project history into Iceberg, Delta,
or flat files under the same projection, window, and failure obligations as
the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `created_at` on both
streams — falls in the half-open interval `[start, end)` against tz-aware
UTC bounds. A server-side time filter SHALL be only a pre-filter: every
record SHALL be re-checked client-side against the exact bounds. The
connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Missing or NULL window time excludes the record

A record whose window time field is missing or NULL SHALL be excluded from
every window, exactly as a NULL time column would be excluded by a SQL range
predicate, and the absence SHALL NOT raise an error.

#### Scenario: Record without a creation time is excluded

- **WHEN** a record returned for the window carries no value for the window time field
- **THEN** the record is skipped and no batch contains it

#### Scenario: Null window time does not raise

- **WHEN** a record's window time field is present with a null value
- **THEN** the record is excluded without raising an error

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `deployments` and `projects`
streams with their declared schemas; the connector MUST NOT introspect the
account to discover streams or columns. Any other stream name SHALL raise
an error listing the declared stream names.

#### Scenario: Declared streams are returned

- **WHEN** `streams()` is called on the connector
- **THEN** exactly the `deployments` and `projects` specs with their declared schemas are returned

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `deployments` or `projects`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection follows the declared schema

Only declared columns SHALL be emitted and undeclared source fields MUST
NOT appear in the output. A declared column other than the window time
field that is absent from every record of a fetched page SHALL raise an
error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column other than the window time field is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

### Requirement: Pagination walks every page of the window

Deployments SHALL be paged newest-to-oldest by feeding the response's
`pagination.next` cursor back as the `until` bound while holding `since` at
the window start, stopping when the cursor is absent, at or before the
window start, or unchanged from the previous request. Projects SHALL be
paged with the `from` continuation cursor until it is absent or unchanged.

#### Scenario: Cursor absent ends deployments paging

- **WHEN** a deployments page response carries no `pagination.next` cursor
- **THEN** extraction ends without requesting further pages

#### Scenario: Cursor reaching the window start ends deployments paging

- **WHEN** the returned cursor is at or before the window start
- **THEN** no further pages are requested even though a cursor was returned

#### Scenario: A repeated cursor cannot loop

- **WHEN** the API returns the same cursor value as the previous request
- **THEN** extraction stops instead of requesting the page again

#### Scenario: Projects continuation cursor walks all pages

- **WHEN** project pages carry successive `from` cursors
- **THEN** every page is fetched until the cursor is absent or unchanged

### Requirement: Re-extraction of an unchanged source is deterministic

The connector SHALL deduplicate records by id across pages, fetch every
page before the first batch, and sort all windowed rows by
`(time field, id)` before emitting fixed-size batches, so repeated
extraction of the same window against an unchanged account produces
identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

#### Scenario: Page overlap does not duplicate records

- **WHEN** two pages of the same response return the same record id
- **THEN** the record is emitted exactly once

#### Scenario: A failed fetch emits zero batches

- **WHEN** a later page request fails after earlier pages succeeded
- **THEN** extraction raises and zero batches are emitted

### Requirement: Configuration comes from arguments or environment

The access token SHALL come from a constructor argument or the
`BALT_VERCEL_TOKEN` environment variable, and optional team scope from a
constructor argument or `BALT_VERCEL_TEAM_ID`, with constructor values
taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Token provided via environment

- **WHEN** the connector is constructed without a token and `BALT_VERCEL_TOKEN` is set
- **THEN** extraction authenticates with that token

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_VERCEL_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no token is available from arguments or environment
- **THEN** the raised error names `BALT_VERCEL_TOKEN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status; HTTP 401/403 SHALL raise an actionable authentication error; HTTP
429 SHALL additionally surface the `Retry-After` and `X-RateLimit-*`
headers. Connection failures SHALL raise a chained `ConnectionError`
preserving the original failure. The connector MUST NOT retry in-process.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes `Retry-After` and the `X-RateLimit-*` headers and no retry is attempted

#### Scenario: Authentication failure is actionable

- **WHEN** the API answers a data request with HTTP 401 or 403
- **THEN** the raised error identifies the endpoint and status and suggests checking the token and team scope

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `api.vercel.com`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not valid JSON of the documented shape
- **THEN** extraction raises naming the endpoint and zero batches are emitted
