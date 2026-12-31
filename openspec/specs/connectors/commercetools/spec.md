# connectors/commercetools Specification

## Purpose

Extracts fixed-schema, window-bounded streams of commercetools products,
orders, and customers from the platform's HTTP APIs so balt pipelines can
load commerce data into Iceberg, Delta, or flat files under the same
projection, window, and failure obligations as the other connectors.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `createdAt` falls in the half-open interval
`[start, end)`. A server-side query predicate MAY narrow the request but SHALL
be treated only as a pre-filter: every record returned SHALL be re-checked
against the exact bounds client-side. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records created at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the records created at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's `createdAt` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records created inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `products`, `orders`, and
`customers` streams with their declared schemas; the connector MUST NOT
introspect the project to discover streams or columns. Only declared columns
SHALL be emitted, undeclared source fields MUST NOT appear in the output, and
a declared column absent from every record of a fetched page SHALL raise an
error identifying the stream and column before any batch is emitted.

#### Scenario: Source gains fields leaves the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable column is absent from some records of a page but present in others
- **THEN** extraction succeeds and the records lacking it emit NULL

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `products`, `orders`, or `customers`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination and batch order are deterministic

Each stream SHALL be fetched with `limit`/`offset` pagination sorted
ascending by `createdAt` with `id` as tie-breaker and `withTotal=false`, and
the connector SHALL sort all windowed rows by `(createdAt, id)` before
emitting fixed-size batches, so repeated extraction of an unchanged source
produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on a short page

- **WHEN** a fetched page contains fewer records than the requested limit
- **THEN** extraction ends without requesting further pages

### Requirement: The offset ceiling splits the window instead of truncating

When a page request would exceed the API's documented maximum offset of
10000, the connector SHALL split the window at its midpoint and re-query each
half from the first page instead of dropping records; only an unsplittable
window SHALL raise an error.

#### Scenario: Offset ceiling splits the window instead of truncating

- **WHEN** the window matches more records than the offset ceiling allows paging through
- **THEN** the window is split and every matching record is still emitted exactly once

#### Scenario: Unsplittable window raises

- **WHEN** splitting reaches the maximum depth and the window still overflows the ceiling
- **THEN** extraction raises an error naming the window and emits zero batches

### Requirement: Configuration comes from arguments or environment

The project key, region, client id, and client secret SHALL come from
constructor arguments or the `BALT_COMMERCETOOLS_PROJECT_KEY`,
`BALT_COMMERCETOOLS_REGION`, `BALT_COMMERCETOOLS_CLIENT_ID`, and
`BALT_COMMERCETOOLS_CLIENT_SECRET` environment variables, with constructor
values taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the four required `BALT_COMMERCETOOLS_*` variables are set
- **THEN** extraction authenticates against that project and region

#### Scenario: Constructor overrides environment

- **WHEN** a client secret is passed to the constructor while `BALT_COMMERCETOOLS_CLIENT_SECRET` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no project key is available from arguments or environment
- **THEN** the raised error names `BALT_COMMERCETOOLS_PROJECT_KEY`

### Requirement: Authentication uses the client-credentials grant

The connector SHALL obtain an access token by POSTing the client-credentials
grant with HTTP Basic client credentials to the region's
`https://auth.<region>.commercetools.com/oauth/token` endpoint, requesting
`BALT_COMMERCETOOLS_SCOPE` or the default `manage_project:<projectKey>` scope,
and SHALL send it as `Authorization: Bearer` on every data request. A token
response lacking an access token SHALL raise before any data request is made.

#### Scenario: Token request shape

- **WHEN** extraction starts with configured credentials
- **THEN** a client-credentials token request carrying the configured scope is made before any data request

#### Scenario: Token response without access token raises

- **WHEN** the token endpoint returns a response with no access token
- **THEN** extraction raises naming the token endpoint and emits zero batches

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint, status,
and the API's error message; rate-limit responses (HTTP 429) SHALL be
surfaced the same way with no in-process retry. Connection failures SHALL
raise a chained `ConnectionError` preserving the original failure, and a
failed token fetch SHALL be chained to its cause and name the auth endpoint.
Malformed (non-JSON or wrong-shaped) responses SHALL raise before any batch
is emitted.

#### Scenario: Rejected credentials

- **WHEN** the API answers a data request with HTTP 401
- **THEN** extraction raises an error including status 401 and the endpoint, with no batch emitted

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the status and response message and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the API host
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed payload

- **WHEN** a data endpoint returns a body that is not the expected JSON object with a results list
- **THEN** extraction raises naming the endpoint and emits zero batches
