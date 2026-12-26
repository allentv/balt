# connectors/instagram Delta Spec

## Purpose

Extract fixed-schema, window-bounded Instagram streams (daily account
insights and post metadata from the Graph API) so balt pipelines can load
Instagram professional-account performance into Iceberg, Delta, or flat files
under the same projection, window, idempotency, and failure obligations as
the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: `since`/`until` request parameters SHALL be computed from
`window.start` and `window.end`, and an emitted row SHALL fall in the
half-open interval `[start, end)` — `account_insights` rows keyed on their
`period_end` timestamp, `media` rows on the post's `timestamp`. The
connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows timestamped 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows timestamped 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Inclusive API bounds never leak into the result

- **WHEN** the inclusive `since`/`until` range returns a value whose timestamp equals `window.end`
- **THEN** that value is dropped by the client-side half-open filter

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Each stream selects its own Graph edge

Each declared stream SHALL be served by its own edge: `account_insights` by
`GET /<ig-account-id>/insights` with `period=day`,
`metric_type=time_series`, a fixed metric list, and window-derived
`since`/`until`; `media` by `GET /<ig-account-id>/media` with an explicit
`fields` list and window-derived `since`/`until`. An extract with a stream
name that was not declared SHALL raise an error listing the declared stream
names.

#### Scenario: Stream selects its edge

- **WHEN** the `media` stream is extracted
- **THEN** the request goes to the media edge with that stream's declared fields

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Account insights rows are long-format

The `account_insights` stream SHALL be long-format: one row per
(`metric`, `period_end`) with the metric name and its value, so a metric
without data contributes no row rather than a NULL-filled one.

#### Scenario: Insights rows are long-format

- **WHEN** the account insights response reports values for two metrics on the same period
- **THEN** two rows are emitted, one per metric, each carrying its metric name, value, and period end

### Requirement: Empty data is not an error and never synthesized

The Graph API returns an empty data set — not zeros — for insight ranges
with no data. A requested metric absent from a successful response SHALL
yield zero rows for that metric (never a NULL- or zero-filled row), and so
SHALL a `values` array that is present but empty; extraction MUST NOT raise
for these cases. A malformed value entry (an entry missing a declared
field) SHALL raise an error identifying the stream and field before any
batch is emitted.

#### Scenario: Metric with no data in range

- **WHEN** a successful insights response omits one of the requested metrics entirely
- **THEN** extraction succeeds and emits rows only for the metrics present, with the declared schema

#### Scenario: Malformed value entry raises with zero batches

- **WHEN** a returned value entry lacks its declared `value` or `period_end`
- **THEN** extraction raises an error identifying the stream and field and emits zero batches

### Requirement: Pagination covers the entire scan

The connector SHALL follow `paging.next` until it is absent, so objects
beyond the first page are still filtered and emitted, and a failure on any
page SHALL abort the extraction rather than emit the pages collected so far.

#### Scenario: Scan spanning multiple pages

- **WHEN** the window's media span more pages than one request returns
- **THEN** extraction follows every `paging.next` link and emits all matching media

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

Each request's `fields` list SHALL mirror exactly the fields declared by
`StreamSpec.schema` for the configured stream. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
row of a successful response SHALL raise an error identifying the stream and
the field before any batch is emitted. Insight values SHALL be emitted as
the declared integer type and timestamps as tz-aware UTC.

#### Scenario: Source gains a field

- **WHEN** the API returns additional fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Configuration comes from arguments or environment

The access token and Instagram account id SHALL come from constructor
arguments or the `BALT_INSTAGRAM_ACCESS_TOKEN` and
`BALT_INSTAGRAM_ACCOUNT_ID` environment variables, and the Graph API version
SHALL be pinned by the connector. The connector MUST NOT hardcode
credentials, MUST NOT mint or refresh OAuth tokens, and SHALL raise an error
naming any missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates against `/<ig-account-id>/insights` and `/<ig-account-id>/media` on the pinned Graph version

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_INSTAGRAM_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no data — including an empty window, a fully
empty-data-set insights response, and a media edge with no posts in range —
extraction SHALL complete successfully and yield zero record batches whose
schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no insight values and no media
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: Empty insights data set

- **WHEN** the insights edge returns a successful response whose `data` array is empty
- **THEN** extraction emits zero batches with the declared schema instead of raising

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`period_end`/`timestamp`
ascending, then `metric`/`id` ascending) so repeated extraction of the same
window against an unchanged account produces identical batches, regardless
of response or page ordering.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Graph API error objects (including `OAuthException` code 190 for invalid or
expired tokens, permission errors, and unsupported-metric errors),
HTTP-level failures, and malformed JSON payloads SHALL raise an error that
includes the reported message and code; no partial batches SHALL be emitted
from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with an error object of type `OAuthException` and code 190
- **THEN** extraction raises an error including the code and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with a `data` array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
