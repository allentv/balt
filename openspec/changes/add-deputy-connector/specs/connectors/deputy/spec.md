# connectors/deputy Delta Spec

## Purpose

Extract fixed-schema, window-bounded workforce streams (employees,
timesheets, leave) from a Deputy install's Resource API so balt pipelines
can load rostering and time data under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and select records whose `Created` timestamp
falls in the half-open interval `[start, end)`. A server-side search
pre-filter MAY narrow the request, but every returned record SHALL be
re-checked against the exact bounds client-side, which is authoritative.
The connector MUST NOT read wall-clock time to derive window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's `Created` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

#### Scenario: Records without a window timestamp are excluded

- **WHEN** a returned record has a null `Created` value
- **THEN** the record is not emitted and extraction does not fail

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the `employees`, `timesheets`, and
`leave` streams with their declared schemas; the connector MUST NOT
introspect the install to discover streams or columns. Only declared
columns SHALL be emitted, undeclared source fields MUST NOT appear in
the output, and a declared column absent from every record of a fetched
page SHALL raise an error identifying the stream and column before any
batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `employees`, `timesheets`, or `leave`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: QUERY pagination is deterministic

Each stream SHALL be fetched with `POST /api/v1/resource/<Object>/QUERY`
requests sorted ascending by `Id` and paged with `start`/`max` offsets of
at most 500 records per request, ending when a page returns fewer records
than requested. All windowed rows SHALL be sorted by `(Created, Id)`
before fixed-size batches are emitted, so re-extracting an unchanged
window produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged install
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on a short page

- **WHEN** a fetched page contains fewer records than the requested page size
- **THEN** extraction ends without requesting further pages

#### Scenario: Full page continues at the next offset

- **WHEN** a page returns the maximum 500 records
- **THEN** the next request advances `start` by exactly the number of records returned

### Requirement: Configuration comes from arguments or environment

The install base URL and API token SHALL come from constructor arguments
or the `BALT_DEPUTY_BASE_URL` and `BALT_DEPUTY_TOKEN` environment
variables, with constructor values taking precedence. Configuration
errors SHALL name the environment variable that would resolve the
problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and both `BALT_DEPUTY_*` variables are set
- **THEN** extraction queries that install

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_DEPUTY_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no base URL is available from arguments or environment
- **THEN** the raised error names `BALT_DEPUTY_BASE_URL`

### Requirement: Authentication uses the install's permanent token

The connector SHALL authenticate every request with an
`Authorization: Bearer` header carrying the configured permanent API
token. A 401 or 403 data response SHALL raise an error identifying the
endpoint and status, with guidance on the usual causes (revoked or wrong
token, or an endpoint the install's plan does not permit).

#### Scenario: Bearer header on every request

- **WHEN** extraction issues a QUERY request with a configured token
- **THEN** the request carries `Authorization: Bearer <token>`

#### Scenario: Rejected token is actionable

- **WHEN** the install answers a data request with HTTP 401
- **THEN** extraction raises naming the endpoint, the status, and the likely token problem

### Requirement: Only read queries are issued

The connector SHALL issue only read operations — QUERY requests against
the Resource API — and MUST NOT call any endpoint that creates, updates,
or deletes Deputy records.

#### Scenario: Extract issues only read queries

- **WHEN** `extract()` runs any stream
- **THEN** every request is a `QUERY` read against a Resource endpoint and no mutating method is used

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status; rate-limit responses (HTTP 429) SHALL additionally surface any
rate-limit headers. Connection failures SHALL raise a chained
`ConnectionError` preserving the original failure. The connector MUST NOT
retry in-process; the orchestrator re-runs the same window, which stays
idempotent. A response body that is not a JSON array SHALL raise before
any batch is emitted.

#### Scenario: Rate limited response is actionable

- **WHEN** the install answers a data request with HTTP 429
- **THEN** the raised error includes any rate-limit headers and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the install domain
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a QUERY response body is not a JSON array
- **THEN** extraction raises naming the endpoint and emits zero batches
