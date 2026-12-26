# connectors/google-analytics Delta Spec

## Purpose

Extract fixed-schema, window-bounded Google Analytics 4 metric streams
(daily events, sessions, and active users) from the GA4 Data API so balt
pipelines can load web analytics into Iceberg, Delta, or flat files under
the same projection, window, idempotency, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: it SHALL request a `dateRanges` start/end date pair derived from
the window (inclusive on both ends) and emit a row only when the row's
`event_date` — the UTC midnight of the reported day — lies in the half-open
interval `[start, end)`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows dated 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows dated 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Boundary days are decided by the connector

- **WHEN** the inclusive query range returns rows for the first or last day of the window
- **THEN** the row at the start day is emitted only when it lies inside `[start, end)`, and a row on the end day is dropped when the window ends at that day's midnight

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: The connector exposes exactly three metric streams

`streams()` SHALL return exactly the streams `events`, `sessions`, and
`active_users`. `events` SHALL carry `event_date`, `event_name`, and
`event_count`; `sessions` SHALL carry `event_date`, `sessions`, and
`screen_page_views`; `active_users` SHALL carry `event_date`,
`active_users`, and `new_users`. Every stream SHALL declare
`event_date` as its partition column.

#### Scenario: Declared streams

- **WHEN** the connector's streams are listed
- **THEN** exactly `events`, `sessions`, and `active_users` are returned with their declared columns

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination covers the whole window

The connector SHALL follow `limit`/`offset` pagination — keeping the
request body identical and advancing only `offset` — until `rowCount` rows
have been read or a page returns no rows, so a report larger than one page
is emitted completely and exactly once.

#### Scenario: Window spanning multiple pages

- **WHEN** the report's `rowCount` exceeds the requested page limit
- **THEN** every page is fetched with an advancing `offset` and every row is emitted exactly once

#### Scenario: Empty report

- **WHEN** a successful `runReport` response contains no rows
- **THEN** extraction completes and emits zero batches with the declared schema

### Requirement: Projection is driven by the declared schema

The requested dimensions and metrics SHALL mirror exactly the fields
declared by the stream's `StreamSpec`. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
row of a successful response SHALL raise an error identifying the stream and
the field before any batch is emitted. String-encoded integer metric values
SHALL be converted to the declared int64 columns.

#### Scenario: Source gains a field

- **WHEN** the API returns dimensions or metrics beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded integer metrics

- **WHEN** the API returns `eventCount`, `sessions`, `screenPageViews`, `activeUsers`, or `newUsers` as JSON strings
- **THEN** emitted batches contain int64 values matching the declared schema

### Requirement: Configuration comes from arguments or environment

The OAuth access token and property id SHALL come from constructor
arguments or the `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN` and
`BALT_GOOGLE_ANALYTICS_PROPERTY_ID` environment variables; the connector
MUST NOT hardcode credentials. Missing required configuration SHALL raise
an error naming the missing setting, and the access token is acquired
outside the connector.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the required environment variables are set
- **THEN** extraction authenticates each `runReport` request with `Authorization: Bearer` against the configured property

#### Scenario: Constructor overrides environment

- **WHEN** an access token is passed to the constructor while `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no property id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no reporting days for the property
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Emission order is deterministic

The connector SHALL emit rows in a stable total order: `event_date`
ascending, then `event_name` ascending for `events`, so repeated extraction
of the same window against an unchanged property produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged property
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication and authorization failures (missing, expired, or invalid
access token; inaccessible property), other non-2xx responses, and
malformed JSON payloads SHALL raise an error that includes the HTTP status
or the reported Google error message; no partial batches SHALL be emitted
from a failed response.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 or 403 carrying a Google error message
- **THEN** extraction raises an error including the status and the reported message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected `runReport` JSON
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
