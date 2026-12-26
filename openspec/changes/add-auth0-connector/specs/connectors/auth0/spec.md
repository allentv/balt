# connectors/auth0 Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Auth0 Management API
so balt pipelines can load user/identity and tenant-log data into Iceberg,
Delta, or flat files under the same projection, window, and failure
obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `created_at` for
`users`, `date` for `logs` — falls in the half-open interval
`[start, end)`. A server-side range query MAY narrow the request but SHALL
be treated only as a pre-filter: every record returned SHALL be re-checked
against the exact bounds client-side. The connector MUST NOT read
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

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `users` and `logs` streams with
their declared schemas; the connector MUST NOT introspect the tenant to
discover streams or columns. Only declared columns SHALL be emitted,
source fields that are not declared MUST NOT appear in the output, and a
declared column absent from every record of a fetched page SHALL raise an
error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `users` or `logs`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination is deterministic and recovers from the search cap

Each stream SHALL be fetched with offset pagination sorted ascending by its
time field under the API's deterministic ordering, and the connector SHALL
sort all windowed rows by `(time field, id)` before emitting fixed-size
batches, so repeated extraction of an unchanged source produces identical
batches. When pagination would exceed the API's 1,000-result search cap,
the connector SHALL split the window at its midpoint and re-query each
half from the first page instead of dropping records.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged tenant
- **THEN** both runs emit the same batches in the same order

#### Scenario: Search cap hit splits the window instead of truncating

- **WHEN** the window's query would return more than the search cap allows to page through
- **THEN** the window is split and every matching record is still emitted exactly once

#### Scenario: Pagination stops on a short page

- **WHEN** a fetched page contains fewer records than the requested page size
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The tenant domain, client id, and client secret SHALL come from
constructor arguments or the `BALT_AUTH0_DOMAIN`, `BALT_AUTH0_CLIENT_ID`,
and `BALT_AUTH0_CLIENT_SECRET` environment variables, with constructor
values taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the three `BALT_AUTH0_*` variables are set
- **THEN** extraction authenticates against that tenant

#### Scenario: Constructor overrides environment

- **WHEN** a client secret is passed to the constructor while `BALT_AUTH0_CLIENT_SECRET` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no domain is available from arguments or environment
- **THEN** the raised error names `BALT_AUTH0_DOMAIN`

### Requirement: Authentication uses the client-credentials grant

The connector SHALL obtain a Management API access token by requesting
the client-credentials grant against the tenant's token endpoint with the
configured client id, client secret, and the Management API audience, and
SHALL send it as `Authorization: Bearer` on every data request. A token
response lacking an access token SHALL raise before any data request is
made.

#### Scenario: Token request shape

- **WHEN** extraction starts with configured credentials
- **THEN** a client-credentials token request carrying the Management API audience is made before any data request

#### Scenario: Token response without access token raises

- **WHEN** the token endpoint returns a successful response with no access token
- **THEN** extraction raises naming the token endpoint and emits zero batches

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
API's rate-limit headers. Connection failures SHALL raise a chained
`ConnectionError` preserving the original failure. The connector MUST NOT
retry in-process; the orchestrator re-runs the same window, which stays
idempotent. Malformed (non-JSON or non-array) list responses SHALL raise
before any batch is emitted.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the rate-limit headers and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the tenant domain
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed list response

- **WHEN** a data endpoint returns a body that is not a JSON array
- **THEN** extraction raises naming the endpoint and emits zero batches
