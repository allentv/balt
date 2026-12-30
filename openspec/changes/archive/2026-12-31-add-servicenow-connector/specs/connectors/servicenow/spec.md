# connectors/servicenow Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the ServiceNow Table API
so balt pipelines can load incident, change-request, and user data into
Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `sys_created_on` falls in the half-open
interval `[start, end)`. A server-side encoded-query range on the same
field MAY narrow the request but SHALL be treated only as a pre-filter:
every record returned SHALL be re-checked against the exact bounds
client-side. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's `sys_created_on` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Timestamp columns are parsed as tz-aware UTC

The instance returns date/time values as `yyyy-MM-dd HH:mm:ss` strings in
UTC. The connector SHALL parse every declared timestamp column into a
tz-aware UTC value; a non-string or unparsable value SHALL raise an error
naming the stream and column before any batch is emitted. An empty or
null value on a nullable timestamp column SHALL emit NULL, and a null
window time SHALL exclude the record from the stream.

#### Scenario: ServiceNow timestamp format is accepted

- **WHEN** a record's `sys_created_on` is `"2026-03-04 05:06:07"`
- **THEN** the emitted value is the tz-aware UTC instant 2026-03-04T05:06:07Z

#### Scenario: Unparsable timestamp raises with zero batches

- **WHEN** a declared timestamp column holds a non-timestamp value
- **THEN** extraction raises naming the stream and column and zero batches are emitted

#### Scenario: Empty nullable timestamp emits NULL

- **WHEN** a record's `closed_at` is an empty string or null
- **THEN** the emitted row carries NULL in `closed_at`

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `incident`, `change_request`,
and `sys_user` streams with their declared schemas; the connector MUST NOT
introspect the instance to discover streams or columns. Only declared
columns SHALL be emitted, undeclared source fields MUST NOT appear in the
output, and a declared column absent from every record of a fetched page
SHALL raise an error identifying the stream and column before any batch is
emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `incident`, `change_request`, or `sys_user`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Offset pagination is deterministic and terminates

Each stream SHALL be fetched with offset pagination that starts at offset
zero on every extraction, ordered ascending by `sys_created_on` with
`sys_id` as the ordering tiebreaker. The offset SHALL advance by the
requested page size, pagination SHALL stop only when a page returns zero
records, and all windowed rows SHALL be sorted by `(sys_created_on,
sys_id)` before fixed-size batches are emitted, so repeated extraction of
an unchanged instance produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged instance
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination restarts from offset zero

- **WHEN** a window is extracted again after an earlier run failed midway
- **THEN** the rerun requests pages from offset zero and reproduces the full window

#### Scenario: Pagination stops on an empty page

- **WHEN** a fetched page contains zero records
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The instance host, username, and password SHALL come from constructor
arguments or the `BALT_SERVICENOW_INSTANCE`,
`BALT_SERVICENOW_USERNAME`, and `BALT_SERVICENOW_PASSWORD` environment
variables, with constructor values taking precedence. Configuration errors
SHALL name the environment variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the three `BALT_SERVICENOW_*` variables are set
- **THEN** extraction authenticates against that instance

#### Scenario: Constructor overrides environment

- **WHEN** a password is passed to the constructor while `BALT_SERVICENOW_PASSWORD` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no instance host is available from arguments or environment
- **THEN** the raised error names `BALT_SERVICENOW_INSTANCE`

### Requirement: Authentication uses HTTP basic credentials

The connector SHALL send `Authorization: Basic` credentials on every data
request to the instance. An HTTP 401 response SHALL raise before any batch
is emitted, with an error identifying the endpoint and pointing at the
configured credentials.

#### Scenario: Basic auth header on data requests

- **WHEN** extraction fetches a page from a table endpoint
- **THEN** the request carries an `Authorization: Basic` header derived from the configured username and password

#### Scenario: Invalid credentials raise with zero batches

- **WHEN** the instance answers a data request with HTTP 401
- **THEN** extraction raises naming the endpoint and emits zero batches

### Requirement: Extraction issues only read-only GET requests

The connector SHALL issue only HTTP GET requests against the Table API
read endpoint and MUST NOT create, update, or delete any record on the
instance.

#### Scenario: Only GET requests are issued

- **WHEN** extraction runs against a mocked transport
- **THEN** every request made uses the GET method against a `/api/now/table/{table}` path

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status. Connection failures SHALL raise a chained `ConnectionError`
preserving the original failure. Malformed (non-JSON) responses, and
bodies whose `result` member is not an array, SHALL raise before any batch
is emitted. The connector MUST NOT retry in-process; the orchestrator
re-runs the same window, which stays idempotent.

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the instance host
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Server error is actionable

- **WHEN** the instance answers a data request with HTTP 503
- **THEN** the raised error includes the endpoint and status and no retry is attempted

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not JSON, or JSON whose `result` is not an array
- **THEN** extraction raises naming the endpoint and emits zero batches
