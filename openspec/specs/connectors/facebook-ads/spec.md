# connectors/facebook-ads Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Facebook Ads daily insights
(campaign and ad performance) from the Meta Marketing API so balt pipelines can
load ad performance into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, translate them into an inclusive `time_ranges` date range with
`time_increment=1`, and emit a row only when its `date_start` (interpreted as
UTC midnight of that date) lies in the half-open interval `[start, end)`.
Insights rows are daily aggregates; the connector MUST NOT fabricate sub-day
rows, and MUST document how a partially covered boundary day is selected.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows dated 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows dated 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Inclusive query bounds never leak into the result

- **WHEN** `time_ranges` returns the window's end day because `until` is inclusive
- **THEN** the row at the end day is dropped when the window ends at that day's midnight

#### Scenario: Sub-day window selects by row timestamp

- **WHEN** extracting with a window that starts mid-day and ends the same day
- **THEN** the daily row whose `date_start` precedes the window is not emitted, and no partial-day row is synthesized

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Each stream selects its own insight level

Each declared stream SHALL be served by the same insights endpoint with the
`level` parameter (`campaign` or `ad`) and stream-specific `fields` that
define that stream, so row granularity per stream is fixed and independent of
account defaults.

#### Scenario: Stream selects its level

- **WHEN** the `ads` stream is extracted
- **THEN** the request carries `level=ad` and the `ads` stream's declared fields

### Requirement: Pagination covers the entire window

The connector SHALL follow `paging.next` until it is absent, so rows beyond
the first page are still emitted, and a failure on any page SHALL abort the
extraction rather than emit the pages collected so far.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more rows than one page returns
- **THEN** extraction follows every `paging.next` link and emits all matching rows

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

The request's `fields` parameter SHALL mirror exactly the fields declared by
`StreamSpec.schema` for the configured stream. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a row
of a successful response SHALL raise an error identifying the stream and the
field before any batch is emitted. String-encoded numbers (impressions,
clicks, spend) SHALL be emitted as the declared Arrow types.

#### Scenario: Source gains a field

- **WHEN** the API returns additional insight fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded metrics

- **WHEN** the API returns impressions, clicks, and spend as JSON strings
- **THEN** emitted batches contain numeric values matching the declared schema

### Requirement: Configuration comes from arguments or environment

The access token and ad account id SHALL come from constructor arguments or
the `BALT_FACEBOOK_ACCESS_TOKEN` and `BALT_FACEBOOK_AD_ACCOUNT_ID` environment
variables; the connector MUST NOT hardcode credentials. Missing configuration
SHALL raise an error naming the missing setting. The OAuth access token is
acquired outside the connector.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against `/act_<account>/insights`

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_FACEBOOK_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no insight rows, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no delivery for any entity
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`date_start`
ascending, then the stream's entity id ascending) so repeated extraction of
the same window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Graph API error objects (including `OAuthException` code 190 for invalid or
expired tokens and permission errors), HTTP-level failures, and malformed JSON
payloads SHALL raise an error that includes the reported message and code;
no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with an error object of type `OAuthException` and code 190
- **THEN** extraction raises an error including the code and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with a `data` array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
