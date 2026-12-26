# connectors/google-play-console Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Google Play app-quality
metric rows (crash and ANR rates) from the Play Developer Reporting API so
balt pipelines can load Play Console vitals into Iceberg, Delta, or flat
files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the metric-set `query` endpoint as `timeline_spec`
HOURLY bounds (`start_time` inclusive, `end_time` exclusive, UTC), and
enforce the half-open interval `[start, end)` on each row's bucket start
timestamp during batch construction, regardless of the API's boundary
semantics.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against hourly rows
  bucketed at 09:00, 10:00, 11:00, and 12:00
- **THEN** only the rows bucketed at 10:00 and 11:00 are emitted

#### Scenario: Boundary rows are decided by the connector

- **WHEN** the API returns a row whose bucket start equals the window start
  or the window end
- **THEN** the row at the start is emitted and the row at the end is not

#### Scenario: Hourly buckets are assigned to the window containing their start

- **WHEN** consecutive windows are extracted back to back against an
  unchanged source
- **THEN** every hourly bucket is emitted exactly once, by the window whose
  `[start, end)` interval contains that bucket's start instant

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `nextPageToken` pagination with `page_size` until
the API reports no further token, so rows beyond the first page are still
emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more rows than one page returns
- **THEN** extraction follows every page token and emits all matching rows

### Requirement: Projection is driven by the declared schema

The connector SHALL request exactly the dimensions and metrics declared by
the stream's `StreamSpec.schema` and emit exactly those fields. Response
fields that are not declared MUST NOT appear in the output, and a declared
field absent from every row of a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional dimensions or metrics beyond those
  declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared dimension or metric is absent from every row in a
  successful response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field is present in some rows but absent from
  others in a successful response
- **THEN** extraction succeeds and the rows missing the field emit NULL

### Requirement: Configuration comes from arguments or environment

The package name and access token SHALL come from constructor arguments or
the `BALT_GOOGLE_PLAY_PACKAGE_NAME` and `BALT_GOOGLE_PLAY_ACCESS_TOKEN`
environment variables, and the stream-to-metric-set mapping SHALL be
configurable by the constructor; the connector MUST NOT hardcode
credentials. Missing configuration SHALL raise an error naming the missing
setting. OAuth token acquisition and refresh happen outside the connector.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and
  `BALT_GOOGLE_PLAY_ACCESS_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a package name or token is passed to the constructor while the
  matching `BALT_GOOGLE_PLAY_*` variable is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no package name or token in
  arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

#### Scenario: Unsupported metric set

- **WHEN** the stream-to-metric-set binding names a metric set the connector
  does not declare a schema for
- **THEN** the connector raises an error listing the supported metric sets

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no datapoints
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The API does not guarantee row order, so the connector SHALL emit rows
ordered by bucket start ascending with the declared dimension columns as
tie-breakers, so repeated extraction of the same window against an unchanged
source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Google API errors (including `PERMISSION_DENIED`,
`RESOURCE_EXHAUSTED` for quota/rate limiting, and `INVALID_ARGUMENT` for
rejected fields), HTTP-level failures, and malformed JSON payloads SHALL
raise an error that includes the reported status/message or failure
context; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 403 and error status
  `PERMISSION_DENIED`
- **THEN** extraction raises an error including the error status and message

#### Scenario: Quota or rate limit exceeded

- **WHEN** the API responds with HTTP 429 and error status
  `RESOURCE_EXHAUSTED`
- **THEN** extraction raises an error including the quota/rate-limit context
  and emits no batches

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  object
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
