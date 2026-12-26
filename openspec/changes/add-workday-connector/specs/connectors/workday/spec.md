# connectors/workday Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from a Workday HCM custom
report published through Reports-as-a-Service (RaaS) so balt pipelines can
load worker data into Iceberg, Delta, or flat files under the same
projection, window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select rows whose report time column — `Hire_Date` for the
`workers` stream — falls in the half-open interval `[start, end)`. The
configured report URL or any value baked into it MAY narrow what the report
returns, but it SHALL NOT decide membership: every returned row SHALL be
re-checked against the exact bounds client-side. The connector MUST NOT read
wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 rows are emitted

#### Scenario: Boundary rows are decided by the exact client-side check

- **WHEN** a row's `Hire_Date` equals the window start or the window end
- **THEN** the row at the start is emitted and the row at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `workers` stream with its
declared schema; the connector MUST NOT fetch the report's XSD, metadata, or
field lists to discover streams or columns. Only declared columns SHALL be
emitted, source fields that are not declared MUST NOT appear in the output,
and a declared column absent from every row of a fetched response SHALL
raise an error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** rows in the window carry report fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every row of the response for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `workers`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Report retrieval is a whole-response parse with deterministic ordering

Each extract SHALL request the configured report URL with `format=json` in a
single GET and SHALL read rows from the response's `Report_Entry` array; a
body that is not JSON, lacks `Report_Entry`, or whose `Report_Entry` is not
an array SHALL raise before any batch is emitted. The connector SHALL sort
all windowed rows by `(Hire_Date, Employee_ID)` before emitting fixed-size
batches, so repeated extraction of an unchanged report produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged report
- **THEN** both runs emit the same batches in the same order

#### Scenario: Rows arrive in any order

- **WHEN** the response's rows are ordered differently between runs
- **THEN** emitted batches are still ordered by `(Hire_Date, Employee_ID)`

#### Scenario: Malformed body raises with zero batches

- **WHEN** the report endpoint returns a body that is not JSON or has no `Report_Entry` array
- **THEN** extraction raises naming the endpoint and emits zero batches

### Requirement: Configuration comes from arguments or environment

The report web-service URL, ISU username, and ISU password SHALL come from
constructor arguments or the `BALT_WORKDAY_REPORT_URL`,
`BALT_WORKDAY_USERNAME`, and `BALT_WORKDAY_PASSWORD` environment variables,
with constructor values taking precedence. The report URL SHALL be an
`https` URL. Configuration errors SHALL name the environment variable that
would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the three `BALT_WORKDAY_*` variables are set
- **THEN** extraction requests that report URL with those credentials

#### Scenario: Constructor overrides environment

- **WHEN** a password is passed to the constructor while `BALT_WORKDAY_PASSWORD` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no report URL is available from arguments or environment
- **THEN** the raised error names `BALT_WORKDAY_REPORT_URL`

#### Scenario: Non-https report URL is rejected

- **WHEN** the configured report URL does not use https
- **THEN** the raised error names `BALT_WORKDAY_REPORT_URL`

### Requirement: Authentication uses HTTP Basic with ISU credentials

Every report request SHALL carry an `Authorization: Basic` header built from
the configured ISU username and password. An HTTP 401 or 403 response SHALL
raise an actionable authentication or authorization error naming the
endpoint and the usual causes (wrong or rotated ISU credentials, report not
shared with the ISU) before any batch is emitted.

#### Scenario: Basic header sent

- **WHEN** extraction requests the report URL with configured credentials
- **THEN** the request carries an `Authorization: Basic` header derived from the configured username and password

#### Scenario: Credentials rejected

- **WHEN** the report endpoint answers the request with HTTP 401
- **THEN** extraction raises naming the endpoint and the credential failure and emits zero batches

#### Scenario: Report not shared with the ISU

- **WHEN** the report endpoint answers with HTTP 403
- **THEN** the raised error names the endpoint and the authorization failure

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no report rows, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching rows
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status. Connection failures SHALL raise a chained `ConnectionError`
preserving the original failure. The connector MUST NOT retry in-process;
the orchestrator re-runs the same window, which stays idempotent. Time
columns SHALL be parsed as ISO-8601 UTC (date-only values at midnight UTC);
a non-string or unparsable value in a time column SHALL raise naming the
stream and column before any batch is emitted.

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the report host
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Server error is actionable

- **WHEN** the report endpoint answers a request with HTTP 500
- **THEN** the raised error includes the endpoint and status and no retry is attempted

#### Scenario: Unparsable time value

- **WHEN** a row's `Hire_Date` value is not an ISO-8601 date or timestamp
- **THEN** extraction raises naming the stream and the column and emits zero batches

### Requirement: Report rows that cannot satisfy the declared schema fail before output

A row whose declared non-time column holds a value of the wrong kind (an
object or array where a scalar is declared) SHALL raise naming the stream
and column before any batch is emitted. A null or absent `Hire_Date` SHALL
exclude the row from the window (SQL NULL semantics); a null or absent
non-time declared column SHALL emit NULL for that row.

#### Scenario: Nested value in a scalar column

- **WHEN** a row's declared scalar column contains a JSON object
- **THEN** extraction raises naming the stream and the column with zero batches

#### Scenario: Null hire date excludes the row

- **WHEN** a row's `Hire_Date` is JSON null or absent
- **THEN** the row is not emitted for any window

#### Scenario: Blank optional value becomes NULL

- **WHEN** a declared non-time column is absent from some rows but present in the response
- **THEN** those rows emit NULL for the column and extraction continues
