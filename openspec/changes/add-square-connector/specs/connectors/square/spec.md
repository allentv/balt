# connectors/square Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Square Connect
API so balt pipelines can load payments, orders, customers, and catalog
data into Iceberg, Delta, or flat files under the same projection,
window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `created_at` field falls in the half-open
interval `[start, end)`. A server-side time filter MAY narrow the request but
SHALL be treated only as a pre-filter: every record returned SHALL be re-checked
against the exact bounds client-side. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Server pre-filter does not decide membership

- **WHEN** the server-side time filter returns a record outside the exact window bounds
- **THEN** the record is excluded by the client-side check and never emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `payments`, `orders`, `customers`,
and `catalog` streams with their declared schemas; the connector MUST NOT
introspect the seller account to discover streams or columns. Only declared
columns SHALL be emitted, undeclared source fields MUST NOT appear in the
output, and a declared column absent from every record of a fetched page SHALL
raise an error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than the four declared streams
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Location scopes are resolved, never defaulted

The `payments` stream SHALL be extracted once per location in the resolved
location list, and the `orders` stream SHALL be extracted in groups of at most
ten location IDs per search request, so records outside the main location are
never silently dropped. The location list SHALL come from
`BALT_SQUARE_LOCATION_IDS` when configured, otherwise from the account's
locations endpoint.

#### Scenario: Multi-location account is fully covered

- **WHEN** extracting payments from an account with several locations and no location override is configured
- **THEN** each location returned by the account's locations endpoint is queried for the window

#### Scenario: Order searches are chunked to ten locations

- **WHEN** the resolved location list contains more than ten location IDs
- **THEN** orders are searched in groups of at most ten location IDs per request

#### Scenario: Location override is honored

- **WHEN** `BALT_SQUARE_LOCATION_IDS` names specific locations
- **THEN** exactly those locations are queried and no discovery request is made

### Requirement: Pagination is deterministic and cursor-driven

Each stream SHALL be paged by forwarding the previous response's cursor with an
otherwise unchanged request, and extraction SHALL stop when a response contains
no cursor. The connector SHALL materialize the whole window before emitting
batches, sort rows by `(created_at, id)`, and emit fixed-size batches, so
repeated extraction of an unchanged account produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on an absent cursor

- **WHEN** a response carries no cursor
- **THEN** extraction ends without issuing further requests for that walk

#### Scenario: Cursor requests keep the original query

- **WHEN** a cursor is followed to fetch the next page
- **THEN** the request repeats the original filters with only the cursor added

### Requirement: Configuration comes from arguments or environment

The access token, base URL, location IDs, and API version SHALL come from
constructor arguments or the `BALT_SQUARE_ACCESS_TOKEN`,
`BALT_SQUARE_BASE_URL`, `BALT_SQUARE_LOCATION_IDS`, and
`BALT_SQUARE_API_VERSION` environment variables, with constructor values
taking precedence. Configuration errors SHALL name the environment variable
that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_SQUARE_ACCESS_TOKEN` is set
- **THEN** data requests authenticate against the configured Square environment

#### Scenario: Constructor overrides environment

- **WHEN** an access token is passed to the constructor while `BALT_SQUARE_ACCESS_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no access token is available from arguments or environment
- **THEN** the raised error names `BALT_SQUARE_ACCESS_TOKEN`

### Requirement: Authentication uses a static bearer access token

The connector SHALL authenticate every request with an `Authorization: Bearer`
header carrying the configured access token — a personal access token or a
pre-obtained OAuth access token — and MUST NOT perform any token exchange,
refresh, or wall-clock expiry check. A data request answered with HTTP 401 or
403 SHALL raise an actionable authentication error naming the endpoint.

#### Scenario: Bearer header on data requests

- **WHEN** extraction requests a page from any stream
- **THEN** the request carries `Authorization: Bearer` with the configured token

#### Scenario: Rejected token raises an actionable error

- **WHEN** the API answers a data request with HTTP 401
- **THEN** extraction raises an authentication error naming the endpoint and the API error category

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with zero
record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint, status, and
the first API error detail; rate-limit responses (HTTP 429) SHALL additionally
surface the `RATE_LIMIT_ERROR` category and `RATE_LIMITED` code. Connection
failures SHALL raise a chained `ConnectionError` preserving the original
failure. The connector MUST NOT retry in-process; the orchestrator re-runs the
same window, which stays idempotent.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the `RATE_LIMITED` code and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the configured base URL
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

### Requirement: Malformed responses raise before any batch

A response body that is not valid JSON, or a JSON body missing the stream's
top-level array key, SHALL raise an error naming the endpoint before any batch
is emitted.

#### Scenario: Malformed list response

- **WHEN** a data endpoint returns a body that is not valid JSON or lacks the stream's array key
- **THEN** extraction raises naming the endpoint and emits zero batches
