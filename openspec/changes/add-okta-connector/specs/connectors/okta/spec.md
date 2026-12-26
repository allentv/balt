# connectors/okta Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Okta REST API —
the org's user identities (`users`) and System Log audit events
(`logs`) — so balt pipelines can load them under the same projection,
window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `created` for `users`,
`published` for `logs` — falls in the half-open interval `[start, end)`.
A server-side query MAY narrow the request but SHALL be treated only as a
pre-filter: every record returned SHALL be re-checked against the exact
bounds client-side. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `users` and `logs` streams with
their declared schemas; the connector MUST NOT introspect the org to
discover streams or columns. Only declared columns SHALL be emitted, source
fields that are not declared MUST NOT appear in the output, and a declared
column absent from every record of a fetched page SHALL raise an error
identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `users` or `logs`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Cursor pagination is deterministic and server-driven

Each stream SHALL be paged with the API's cursor pagination, following each
response's `rel="next"` link verbatim instead of constructing cursors, and
SHALL stop when a response carries no `next` link. The connector SHALL sort
all windowed rows by `(time field, id)` before emitting fixed-size batches,
so repeated extraction of an unchanged source produces identical batches,
and SHALL emit every matching record exactly once even across many pages.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged org
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination follows the server's next link

- **WHEN** a page response carries a `rel="next"` link
- **THEN** the following request uses that link rather than a cursor built by the connector

#### Scenario: Pagination stops when no next link remains

- **WHEN** a page response carries no `rel="next"` link
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The org URL and API token SHALL come from constructor arguments or the
`BALT_OKTA_ORG_URL` and `BALT_OKTA_API_TOKEN` environment variables, with
constructor values taking precedence. Configuration errors SHALL name the
environment variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and both `BALT_OKTA_*` variables are set
- **THEN** extraction authenticates against that org

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_OKTA_API_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no org URL is available from arguments or environment
- **THEN** the raised error names `BALT_OKTA_ORG_URL`

### Requirement: Authentication uses the SSWS API-token scheme

Every data request SHALL carry `Authorization: SSWS <token>` with the
configured API token. A data request rejected with HTTP 401 or 403 SHALL
raise an error identifying the endpoint and status and naming the required
read scopes before any batch is emitted.

#### Scenario: Token is sent on every request

- **WHEN** extraction fetches any page of either stream
- **THEN** the request carries the `Authorization: SSWS` header

#### Scenario: Unauthorized request raises actionably

- **WHEN** the API answers a data request with HTTP 401
- **THEN** extraction raises naming the endpoint, the status, and the required read scopes, and emits zero batches

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status; rate-limit responses (HTTP 429) SHALL additionally surface the
API's `X-Rate-Limit-*` headers. Connection failures SHALL raise a chained
`ConnectionError` preserving the original failure. The connector MUST NOT
retry in-process; the orchestrator re-runs the same window, which stays
idempotent. Malformed (non-JSON or non-array) list responses SHALL raise
before any batch is emitted.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the rate-limit headers and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the org domain
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed list response

- **WHEN** a data endpoint returns a body that is not a JSON array
- **THEN** extraction raises naming the endpoint and emits zero batches
