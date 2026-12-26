# connectors/google-ads Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Google Ads campaign
statistics (impressions, clicks, cost) from the Google Ads REST API so balt
pipelines can load ad performance into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, translate them into a `segments.date` date range in the GAQL query,
and emit a row only when its `segments.date` (interpreted as UTC midnight of
that date) lies in the half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows dated 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows dated 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Boundary dates are decided by the connector

- **WHEN** the query range (inclusive on both ends) returns a row whose date equals the first or last day of the window
- **THEN** the row at the start day is emitted only when it lies inside `[start, end)`, and the row at the end day is dropped when the window ends at that day's midnight

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Single streamed response covers the whole window

`searchStream` returns all results in one streamed JSON array with no
`pageToken`; the connector SHALL parse every result object in the array so all
rows of the window are emitted, and SHALL treat a non-array or otherwise
malformed body as an error rather than emitting partial results.

#### Scenario: Window spanning multiple result objects

- **WHEN** the streamed array contains more than one result object
- **THEN** extraction parses every object and emits all matching rows exactly once

### Requirement: Projection is driven by the declared schema

The GAQL `SELECT` list SHALL mirror exactly the fields declared by
`StreamSpec.schema`. Response fields that are not declared MUST NOT appear in
the output, and a declared field absent from a row of a successful response
SHALL raise an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** Google returns campaign fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded numeric metrics

- **WHEN** the API returns `metrics.impressions`, `metrics.clicks`, or `metrics.cost_micros` as JSON strings
- **THEN** emitted batches contain int64 values matching the declared schema

### Requirement: Configuration comes from arguments or environment

The access token, customer id, and optional login customer id SHALL come from
constructor arguments or the `BALT_GOOGLE_ADS_ACCESS_TOKEN`,
`BALT_GOOGLE_ADS_CUSTOMER_ID`, and `BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID`
environment variables respectively; the connector MUST NOT hardcode
credentials. Missing required configuration SHALL raise an error naming the
missing setting. The OAuth access token is acquired outside the connector;
no developer token is required or sent (sunset 2026-09-09).

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the required environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` and the configured customer id

#### Scenario: Constructor overrides environment

- **WHEN** an access token is passed to the constructor while `BALT_GOOGLE_ADS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Manager accounts send the login customer id

- **WHEN** a login customer id is configured
- **THEN** requests carry the `login-customer-id` header without hyphens, and when it is unset the header is omitted

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with zero
record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no serving days for any campaign
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`segments.date`
ascending, then `campaign.id` ascending) so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication and authorization failures (missing or invalid access token,
inaccessible customer), other non-2xx responses, GAQL
query errors, and malformed JSON payloads SHALL raise an error that includes
the HTTP status or the reported Google error message; no partial batches SHALL
be emitted from a failed response.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 or 403 carrying a Google error message
- **THEN** extraction raises an error including the status and the reported message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON array of result objects
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
