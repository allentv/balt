# connectors/cursor Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Cursor Team Admin
API so balt pipelines can load per-member usage and audit-event data into
Iceberg, Delta, or flat files under the same projection, window, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and select records whose stream time field —
`date` for `daily_usage`, `timestamp` for `audit_logs` — falls in the
half-open interval `[start, end)`. The request range sent to the API
SHALL be computed only from that window, and every returned record SHALL
be re-checked against the exact half-open bounds of the segment that
requested it. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Record with a missing or null time value is excluded

- **WHEN** a returned record has no value for the stream's time field
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `daily_usage` and `audit_logs`
streams with their declared schemas; the connector MUST NOT introspect
the team to discover streams or columns. Only declared columns SHALL be
emitted, source fields that are not declared MUST NOT appear in the
output, and a declared column absent from every record of a fetched page
SHALL raise an error identifying the stream and column before any batch
is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `daily_usage` or `audit_logs`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Long windows are split into 30-day request segments

Both data endpoints cap a single request's date range at 30 days, so the
connector SHALL split any longer window into consecutive half-open
segments of at most 30 days that exactly partition the window and SHALL
request each segment in order with explicit bounds. Every record returned
for a segment SHALL be re-checked against that segment's half-open
bounds, so a record falling exactly on a segment boundary is emitted by
exactly one segment.

#### Scenario: Window longer than the range cap is chunked

- **WHEN** the window spans 90 days
- **THEN** three ordered segment requests cover the window and every matching record is emitted exactly once

#### Scenario: Segment boundary record is not duplicated

- **WHEN** a record's time equals the start instant of the second segment
- **THEN** it is emitted exactly once, by the second segment

#### Scenario: Window within the cap is a single request range

- **WHEN** the window spans at most 30 days
- **THEN** exactly one request range covering the whole window is used

### Requirement: Pagination and ordering are deterministic

Each segment SHALL be paged sequentially with explicit `page` and
`pageSize` parameters until the API reports no next page or a page
returns fewer rows than requested, and the connector MUST NOT parallelize
requests. The whole window SHALL be collected before the first batch is
emitted, rows SHALL be sorted by `(time field, id)`, and `event_data`
SHALL be serialized canonically, so repeated extraction of an unchanged
source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged team
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on a short page

- **WHEN** a fetched page contains fewer rows than the requested page size
- **THEN** extraction ends without requesting further pages

#### Scenario: Pagination stops when the API reports no next page

- **WHEN** the API's pagination object reports no next page after a full page
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The Team API key SHALL come from a constructor argument or the
`BALT_CURSOR_API_KEY` environment variable, with the constructor value
taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Key provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_CURSOR_API_KEY` is set
- **THEN** extraction authenticates with that key

#### Scenario: Constructor overrides environment

- **WHEN** a key is passed to the constructor while `BALT_CURSOR_API_KEY` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no API key is available from arguments or environment
- **THEN** the raised error names `BALT_CURSOR_API_KEY`

### Requirement: Authentication uses HTTP Basic with the API key

Every data request SHALL authenticate with HTTP Basic using the API key
as the username and an empty password. A request answered with HTTP 401
or 403 SHALL raise an error identifying the endpoint and explaining that
the key is invalid, revoked, or missing the endpoint's required scope,
before any batch is emitted.

#### Scenario: Basic auth header shape

- **WHEN** extraction starts with a configured API key
- **THEN** every data request carries `Authorization: Basic` with the key as the username and an empty password

#### Scenario: Rejected key raises an actionable error

- **WHEN** the API answers a data request with HTTP 401 or 403
- **THEN** extraction raises naming the endpoint and the authentication cause and emits zero batches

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
response's `Retry-After` header. Connection failures SHALL raise a
chained `ConnectionError` preserving the original failure, and malformed
(non-JSON or unexpected-shape) responses SHALL raise before any batch is
emitted. The connector MUST NOT retry in-process; the orchestrator
re-runs the same window, which stays idempotent.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the `Retry-After` value and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `api.cursor.com`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not the documented JSON object shape
- **THEN** extraction raises naming the endpoint and emits zero batches
