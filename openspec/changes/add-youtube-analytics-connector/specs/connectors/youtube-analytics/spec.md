# connectors/youtube-analytics Delta Spec

## Purpose

Extract fixed-schema, window-bounded daily YouTube Analytics reports
(channel-level and per-video) from the YouTube Analytics API's `reports.query`
method so balt pipelines can load views, watch time, and subscriber metrics
into Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: `startDate`/`endDate` SHALL be computed from the window's dates
only, and the connector MUST NOT read wall-clock time when deriving window
bounds. A row SHALL be emitted only when its `day`, interpreted as UTC
midnight of the reported day, lies in the half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows for 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows for 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Inclusive end date never leaks into the result

- **WHEN** `endDate` is inclusive and the response contains the window's end day
- **THEN** the end day's row is dropped when the window ends at that day's midnight

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Day rows are never synthesized

Reports are day-granularity aggregates: the connector MUST NOT fabricate
sub-day rows, and a window whose days are entirely outside the report's
returned data SHALL yield a valid zero-row stream rather than an error —
including recent windows for which analytics data has not yet been
processed.

#### Scenario: Sub-day window selects by row timestamp

- **WHEN** extracting with a window that starts and ends within the same UTC day
- **THEN** zero rows are emitted and no partial-day row is synthesized

#### Scenario: Not-yet-processed days yield an empty stream

- **WHEN** the requested days have no processed analytics rows yet
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Each declared stream fixes its dimensions and metrics

The `daily` stream SHALL request `dimensions=day`, and the `video_daily`
stream SHALL request `dimensions=day,video`; each stream SHALL request
exactly its declared metric list, and the request SHALL include a stable
sort so response rows are ordered deterministically. An extract with a
stream name that was not declared SHALL raise an error listing the declared
stream names.

#### Scenario: Stream selects its query shape

- **WHEN** the `video_daily` stream is extracted
- **THEN** the request carries `dimensions=day,video` and the `video_daily` stream's declared metrics

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by columnHeaders and the declared schema

The response's `columnHeaders` SHALL be matched positionally against the
columns declared by `StreamSpec.schema`; only declared columns MUST appear
in the output, and a declared column missing from `columnHeaders` or absent
from a row SHALL raise an error identifying the stream and the column before
any batch is emitted. Undeclared headers SHALL be ignored and never widen
the schema. A response without a `rows` array SHALL yield zero batches with
the declared schema.

#### Scenario: Source gains a column

- **WHEN** the response's `columnHeaders` include a metric the stream did not declare
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared column missing from the response

- **WHEN** a declared column is absent from `columnHeaders`
- **THEN** extraction raises an error identifying that column and emits zero batches

#### Scenario: Row shorter than the header list

- **WHEN** a response row carries fewer values than `columnHeaders`
- **THEN** extraction raises an actionable error and emits zero batches

### Requirement: Configuration comes from arguments or environment

The OAuth access token SHALL come from a constructor argument or the
`BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN` environment variable; the optional
`BALT_YOUTUBE_ANALYTICS_CHANNEL_ID` SHALL select the channel (defaulting to
`channel==MINE` when unset). The connector MUST NOT hardcode credentials or
run an OAuth flow, and missing configuration SHALL raise an error naming the
missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the environment variable is set
- **THEN** extraction authenticates with `Authorization: Bearer` against the reports endpoint

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Channel selection defaults to the authenticated channel

- **WHEN** no channel id is configured
- **THEN** the request carries `ids=channel==MINE`

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order — `daily` by
ascending day, `video_daily` by ascending (`day`, `video`) — so repeated
extraction of the same window against an unchanged source produces identical
batches in the same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

API error objects (carrying `code` and `message`, including authorization
failures), HTTP-level failures, and malformed JSON bodies SHALL raise an
error that includes the reported code and message; no partial batches SHALL
be emitted from a failed response.

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 401 and an error object with code 401
- **THEN** extraction raises an error including the code and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON structure with `columnHeaders`
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
