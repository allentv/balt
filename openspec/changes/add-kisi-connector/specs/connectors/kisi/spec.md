# connectors/kisi Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Kisi REST API so balt
pipelines can load physical-access data — groups, members, doors, and the
audit event history — into Iceberg, Delta, or flat files under the same
projection, window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `created_at` for
`groups`, `users`, `locks`, and each `events` record — falling inside the
half-open interval `[start, end)`. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Server-side narrowing is only a pre-filter

The `events` extraction MAY send the window bounds as the event set's
creation-date interval to narrow the request, and entity streams MAY pass
server filters, but such narrowing SHALL never decide membership: every
returned record SHALL be re-checked against the exact half-open bounds
client-side, whatever inclusiveness the API applies to its interval.

#### Scenario: Inclusive server interval still yields half-open output

- **WHEN** the API's interval returns a record timestamped exactly at the window end
- **THEN** the client-side check excludes it and it is never emitted

#### Scenario: Pre-filter missing or ignored still produces correct output

- **WHEN** an endpoint offers no server-side time filter and returns records outside the window
- **THEN** only records inside `[start, end)` are emitted after client-side filtering

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `groups`, `users`, `locks`, and
`events` streams with their declared schemas; the connector MUST NOT
introspect the organization to discover streams or columns. Only declared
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

- **WHEN** extract is called with a stream name other than `groups`, `users`, `locks`, or `events`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Collection streams page deterministically

The `groups`, `users`, and `locks` streams SHALL page through the collection
with a fixed page size and ascending offset, stop when a page holds fewer
records than the page size, and raise an actionable error rather than
silently truncate if the API's 20,000-offset ceiling is reached while full
pages continue. Windowed rows SHALL be sorted by `(created_at, id)` before
fixed-size batches so reruns over an unchanged organization are identical.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged organization
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops on a short page

- **WHEN** a fetched page contains fewer records than the requested page size
- **THEN** extraction ends without requesting further pages

#### Scenario: Offset ceiling raises instead of truncating

- **WHEN** a full page is returned at the API's maximum offset
- **THEN** extraction raises an actionable error naming the stream and the offset ceiling

### Requirement: Event extraction uses bounded event sets

The `events` stream SHALL be fetched by creating an event-set query whose
interval covers the window, polling that set until its status is finished,
and following its cursor until the cursor is exhausted; a failed status
SHALL raise before any batch is emitted. A window wider than the API's
90-day interval cap SHALL be split at its midpoint and each half queried
separately instead of truncating.

#### Scenario: Window wider than 90 days is split, not truncated

- **WHEN** the requested window exceeds the maximum interval the API accepts
- **THEN** the window is split at its midpoint and every matching event is still emitted exactly once

#### Scenario: Failed event set raises with zero batches

- **WHEN** a created event set reports a failed status
- **THEN** extraction raises naming the event set and zero batches are emitted

#### Scenario: Cursor exhaustion ends pagination

- **WHEN** a finished event set reports no further cursor
- **THEN** extraction ends without requesting another page

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor argument or the
`BALT_KISI_API_KEY` environment variable, with the constructor value
taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_KISI_API_KEY` is set
- **THEN** extraction authenticates against the Kisi API with that key

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while `BALT_KISI_API_KEY` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no API key is available from arguments or environment
- **THEN** the raised error names `BALT_KISI_API_KEY`

### Requirement: Requests authenticate with the KISI-LOGIN header

Every request SHALL carry `Authorization: KISI-LOGIN <api_key>` together
with JSON `Accept` and `Content-Type` headers. A 401 or 403 response SHALL
raise an actionable error naming the endpoint and status before any batch
is emitted.

#### Scenario: Header is sent on every request

- **WHEN** extraction runs any stream's requests
- **THEN** each request carries the `KISI-LOGIN` authorization header and JSON content headers

#### Scenario: Rejected key raises an actionable error

- **WHEN** the API answers with HTTP 401 or 403
- **THEN** extraction raises naming the endpoint and status and zero batches are emitted

### Requirement: Extraction issues only read operations

The connector MUST NOT mutate Kisi resources: no unlock calls, no group,
member, or lock writes, no report, import, or guest creation. The only
non-GET request SHALL be the event-set query, which reads event history
without modifying organization data.

#### Scenario: Only list and query endpoints are requested

- **WHEN** extracting any stream with a capturing transport
- **THEN** the requests issued are limited to list endpoints and the event-set query

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

HTTP error responses SHALL raise an error identifying the endpoint and
status with the response body snippet; rate-limit responses (HTTP 429)
SHALL additionally name the documented limits (5 requests per second per
user, 1 per second for event-set creation). Connection failures SHALL
raise a chained `ConnectionError` preserving the original failure, and
malformed list bodies SHALL raise before any batch is emitted. The
connector MUST NOT retry failed requests in-process.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers with HTTP 429
- **THEN** the raised error identifies the endpoint and the documented rate limits and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the Kisi API
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed list response

- **WHEN** a list endpoint returns a body that is not a JSON array
- **THEN** extraction raises naming the endpoint and emits zero batches
