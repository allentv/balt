# connectors/appsflyer Delta Spec

## Purpose

Extract fixed-schema, window-bounded aggregate and install-attribution
streams from the AppsFlyer Pull API so balt pipelines can load AppsFlyer
campaign performance and attribution data under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument. For `aggregates` it SHALL request inclusive
`from`/`to` attribution dates covering the window's days and emit only
rows whose `Date` falls in `[start, end)`. For `installs` it SHALL request
`from` = `window.start` and `to` = `window.end` as `yyyy-mm-dd hh:mm:ss`
(`from` inclusive, `to` exclusive) and re-check each row's `Install Time`
against `[start, end)`. Wall-clock time MUST NOT be used for bounds.

#### Scenario: Aggregate boundary days

- **WHEN** extracting `aggregates` with window
  `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows dated 2025-12-31,
  2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the 2026-01-01 and 2026-01-02 rows are emitted

#### Scenario: Install boundary timestamps

- **WHEN** extracting `installs` with window `[start, end)` against installs
  at `start`, at `end - 1 s`, and exactly at `end`
- **THEN** the installs at `start` and `end - 1 s` are emitted and the
  install at `end` is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows whose timestamps lie inside
  that historical window

### Requirement: Every pull is integrity-verified before any batch

Because AppsFlyer publishes no checksum on Pull API responses, the
connector SHALL verify every response before emitting: a non-CSV error
body (`Limit reached...`, HTML, plain-text error) SHALL raise naming the
payload kind, the CSV header SHALL carry every declared column, and every
data row SHALL have exactly the header's column count. Any such failure
SHALL emit zero batches.

#### Scenario: Rate-limit body is not parsed as CSV

- **WHEN** the endpoint answers with a body starting `Limit reached`
- **THEN** extraction raises naming the non-CSV payload and zero batches are
  emitted

#### Scenario: Ragged row raises with zero batches

- **WHEN** a CSV data row has a different column count than the header
- **THEN** extraction raises describing the row-count mismatch and zero
  batches are emitted

### Requirement: A row count at the maximum is truncation

The `installs` stream SHALL request `maximum_rows=1000000` and SHALL raise
naming the row limit when a response contains exactly that many rows,
because a cap hit means rows may be missing; zero batches are emitted.

#### Scenario: Row count at the maximum is truncation

- **WHEN** the response contains exactly the requested `maximum_rows` row
  cap
- **THEN** extraction raises naming the row limit so a narrower window can
  be requested, and zero batches are emitted

### Requirement: Streams are fixed report configurations

The connector SHALL expose exactly two streams with module-level fixed
schemas: `aggregates` (the `partners_by_date_report` aggregate report with
`timezone=UTC`) and `installs` (the raw-data `installs_report` with
`timezone=UTC`), each requesting its own endpoint and declared columns. An
extract with a stream name that was not declared SHALL raise an error
listing the declared stream names.

#### Scenario: Each stream requests its own endpoint

- **WHEN** `installs` is extracted
- **THEN** the request targets the raw-data installs report path with
  `timezone=UTC`

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Records carry exactly the declared columns

Each emitted row SHALL carry exactly the columns declared by its stream's
`StreamSpec`, projected by column label from the CSV header row: date
columns parsed into date32, timestamp columns parsed into tz-aware UTC
Arrow timestamps, numeric metrics parsed into their declared numeric types,
and string fields copied as strings.

#### Scenario: Declared columns are projected from the CSV header

- **WHEN** a report CSV contains the declared columns plus dozens of
  undeclared default fields (contributor columns, identifiers, geo detail)
- **THEN** emitted batches carry only the declared columns with values
  converted to the declared types

### Requirement: Schema drift cannot widen or silently null-fill output

CSV columns not declared by the stream MUST NOT appear in the output: extra
header labels SHALL never widen the emitted schema. A declared column
absent from the CSV header SHALL raise an error naming the stream and the
column with zero batches emitted, as SHALL a row whose declared
non-nullable value is empty. The connector MUST NOT null-fill missing
declared non-nullable columns.

#### Scenario: Added report column leaves the stream unchanged

- **WHEN** AppsFlyer adds a field to the report that the stream does not
  declare
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared column missing from the header raises with zero batches

- **WHEN** a report CSV header lacks a column the stream declares
- **THEN** extraction raises naming the stream and the column and zero
  batches are emitted

### Requirement: Emission order is deterministic

Rows SHALL be emitted ordered by the window timestamp first (`Date` for
`aggregates`, `Install Time` for `installs`) ascending, then by the
remaining declared columns in declaration order (NULL sorting before any
non-NULL value), regardless of CSV line order, so an unchanged window
always yields the same sequence of records.

#### Scenario: CSV line order is not trusted

- **WHEN** CSV lines arrive in an order different from their timestamps
- **THEN** emitted records are ordered by ascending window timestamp, then
  by the remaining declared columns

### Requirement: Configuration comes from arguments or environment

The app id and API token SHALL come from constructor arguments or the
`BALT_APPSFYER_APP_ID` and `BALT_APPSFYER_API_TOKEN` environment
variables; constructor arguments SHALL override the environment, and a
missing value SHALL raise naming the offending `BALT_APPSFYER_*` variable.
Requests SHALL authenticate with `Authorization: Bearer <token>`.

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while
  `BALT_APPSFYER_API_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** the connector is constructed with neither a token argument nor
  `BALT_APPSFYER_API_TOKEN`
- **THEN** the raised error names `BALT_APPSFYER_API_TOKEN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows — an empty window and a CSV containing only
its header — extraction SHALL complete successfully and yield zero record
batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching rows on either stream
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged AppsFlyer
account SHALL produce identical batches in the same order, because bounds
come from the window and ordering is a total order over the rows
themselves.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against unchanged reports
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors before any batch

HTTP failures during report pulls SHALL raise errors carrying the status,
endpoint, and a body snippet (401/403 naming the rejected token, 404 naming
the app id), and a failure on any requested slice SHALL abort the whole
extract with zero batches emitted (rows are buffered before emission).

#### Scenario: Rejected token

- **WHEN** an endpoint answers 401 for a report request
- **THEN** extraction raises an error that includes the 401 status and the
  endpoint, and zero batches are emitted

#### Scenario: Failure after a successful slice emits nothing

- **WHEN** the first report slice parses but a later request fails
- **THEN** zero batches are emitted and the error preserves the failing
  response
