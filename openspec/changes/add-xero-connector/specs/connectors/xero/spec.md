# connectors/xero Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Xero Accounting API
so balt pipelines can load invoice, contact, and payment data into
Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose time field — `UpdatedDateUTC` for every
stream — falls in the half-open interval `[start, end)`. A server-side
`where` query MAY narrow the request but SHALL be treated only as a
pre-filter: every record returned SHALL be re-checked against the exact
bounds client-side. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's `UpdatedDateUTC` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `invoices`, `contacts`, and
`payments` streams with their declared schemas; the connector MUST NOT
introspect the organisation to discover streams or columns. Only declared
columns SHALL be emitted, source fields that are not declared MUST NOT
appear in the output, and a declared column absent from every record of a
fetched page SHALL raise an error identifying the stream and column before
any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `invoices`, `contacts`, or `payments`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination is deterministic and page-complete

Each stream SHALL be fetched with the documented `page` and `pageSize`
query parameters (an explicit `pageSize` of 100, within the API's 1–1000
range) under the API's default ordering of `UpdatedDateUTC` ascending
with the record id as tie-breaker, so pages stay consistent with one
another. The connector SHALL stop at a short page or at the last page
reported by the response's pagination metadata, and SHALL reject a
malformed page response before any batch is emitted.

#### Scenario: Pagination stops at the reported last page

- **WHEN** the final page contains fewer records than `pageSize` or the pagination metadata reports no further page
- **THEN** extraction ends without requesting further pages

#### Scenario: Malformed page response raises with zero batches

- **WHEN** a page response is not valid JSON or lacks its pagination metadata
- **THEN** extraction raises naming the endpoint and emits zero batches

### Requirement: Reruns emit identical batches

The connector SHALL sort all windowed rows by `(UpdatedDateUTC, id)`
before emitting fixed-size batches, so repeated extraction of an
unchanged organisation produces identical batches in the same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged organisation
- **THEN** both runs emit the same batches in the same order

### Requirement: Configuration comes from arguments or environment

The client id, client secret, tenant id, and refresh-token file path SHALL
come from constructor arguments or the `BALT_XERO_CLIENT_ID`,
`BALT_XERO_CLIENT_SECRET`, `BALT_XERO_TENANT_ID`, and
`BALT_XERO_REFRESH_TOKEN_FILE` environment variables, with constructor
values taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the four `BALT_XERO_*` variables are set
- **THEN** extraction authenticates against that tenant

#### Scenario: Constructor overrides environment

- **WHEN** a tenant id is passed to the constructor while `BALT_XERO_TENANT_ID` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no tenant id is available from arguments or environment
- **THEN** the raised error names `BALT_XERO_TENANT_ID`

### Requirement: Authentication refreshes once per extract

The connector SHALL exchange the stored refresh token at Xero's token
endpoint with HTTP Basic client credentials and
`grant_type=refresh_token` before any data request, and SHALL send the
resulting access token as `Authorization: Bearer` together with the
configured tenant id header on every data request. A token response
lacking an access token SHALL raise before any data request is made.

#### Scenario: Refresh request shape

- **WHEN** extraction starts with a configured refresh-token file
- **THEN** a refresh_token grant request is made to the token endpoint before any data request

#### Scenario: Token response without access token raises

- **WHEN** the token endpoint returns a successful response with no access token
- **THEN** extraction raises naming the token endpoint and emits zero batches

### Requirement: Token rotation is persisted

After a successful refresh the connector SHALL write the refresh token
returned by the token response back to the configured refresh-token
file, so the next run can authenticate without re-authorization.

#### Scenario: Rotated refresh token is persisted

- **WHEN** the token response returns a new refresh token
- **THEN** the refresh-token file is updated with the new value so the next run can authenticate

### Requirement: Data access is read-only

The connector SHALL issue only `GET` requests against the Accounting
API; state-changing methods MUST NOT be sent to any data endpoint.

#### Scenario: Every data request is a GET

- **WHEN** any stream is extracted
- **THEN** every request to the Accounting API uses the GET method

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
API's rate-limit problem and `Retry-After` information. Token-endpoint
failures SHALL chain to the original failure, and connection failures
SHALL raise a chained `ConnectionError` preserving the original failure.
The connector MUST NOT retry in-process; the orchestrator re-runs the
same window, which stays idempotent.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the rate-limit details and no retry is attempted

#### Scenario: Token endpoint rejects the refresh token

- **WHEN** the token endpoint answers with an invalid-grant style failure
- **THEN** extraction raises a chained error identifying the token endpoint and the refresh-token file

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the Xero API
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure
