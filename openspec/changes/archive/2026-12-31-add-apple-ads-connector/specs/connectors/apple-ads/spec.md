# connectors/apple-ads Delta Spec

## Purpose

Extract fixed-schema, window-bounded Apple Ads report streams (daily campaign
and ad group performance) from the Apple Ads Platform API so balt pipelines
can load App Store ad performance into Iceberg, Delta, or flat files under the
same projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: the request `timeRange` SHALL be computed from `window.start` and
`window.end` (over-fetching at most one boundary day), and a row SHALL be
emitted only when its `event_date`'s UTC midnight lies in the half-open
interval `[start, end)`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows dated 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows dated 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Inclusive query bounds never leak into the result

- **WHEN** the inclusive `timeRange` end date returns a row for the window's final boundary day
- **THEN** that row is dropped when the window ends at that day's midnight

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Long windows are split into API-sized chunks

Because `DAILY` report requests are capped at 90-day spans, the connector
SHALL split any window whose date span exceeds that cap into consecutive
chunks, each fully requested and filtered under the same half-open rule, so
the union of chunk results equals the single-window result. A chunk covering a
single calendar day SHALL request the report without `granularity` and read
its aggregate metrics as that day's row.

#### Scenario: Window spanning the per-request cap

- **WHEN** extracting a window covering more than 90 days of daily rows
- **THEN** the connector issues multiple bounded report requests and emits every matching row exactly once

#### Scenario: Single-day chunk omits granularity

- **WHEN** a chunk covers exactly one calendar day
- **THEN** the request carries no `granularity` and the aggregate metrics are emitted as that day's row

### Requirement: Each stream selects its own report endpoint

Each declared stream SHALL be served by its own report endpoint:
`campaigns` by the apps campaigns report and `ad_groups` by the apps ad
groups report. An extract with a stream name that was not declared SHALL
raise an error listing the declared stream names.

#### Scenario: Stream selects its endpoint

- **WHEN** the `campaigns` stream is extracted
- **THEN** the request goes to the apps campaigns report endpoint with that stream's declared fields

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Ad group extraction enumerates campaigns first

Because ad group reports require a `campaignId` filter, extracting
`ad_groups` SHALL first enumerate the account's campaigns for the same time
range — including campaigns with no metric activity — and then query each
enumerated campaign, so ad groups of inactive campaigns are not silently
missed.

#### Scenario: Ad group extraction enumerates campaigns first

- **WHEN** the `ad_groups` stream is extracted
- **THEN** campaigns are enumerated for the window's time range (including zero-activity campaigns) before any ad group report is requested

### Requirement: Pagination covers the entire result

The connector SHALL follow the report's `pagination` block until every row
reported by the endpoint has been collected, and a failure on any chunk or
page SHALL abort the extraction rather than emit the rows collected so far.

#### Scenario: Result spanning multiple pages

- **WHEN** a report returns more rows than one page contains
- **THEN** extraction follows pagination until all reported rows are collected and emits all matching rows

#### Scenario: Failed chunk aborts cleanly

- **WHEN** a later chunk or page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

Each request's `fields` list SHALL mirror exactly the fields declared by
`StreamSpec.schema` for the configured stream. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
row of a successful response SHALL raise an error identifying the stream and
the field before any batch is emitted. String-encoded metric amounts
(`localSpend.amount`) SHALL be emitted as the declared Arrow types alongside
their currency.

#### Scenario: Source gains a field

- **WHEN** the API returns additional report fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded spend

- **WHEN** the API returns the spend amount as a JSON string inside an object with its currency
- **THEN** emitted batches contain a numeric spend value and its currency matching the declared schema

### Requirement: Configuration comes from arguments or environment

The access token and ad account id SHALL come from constructor arguments or
the `BALT_APPLE_ADS_ACCESS_TOKEN` and `BALT_APPLE_ADS_AD_ACCOUNT_ID`
environment variables; the report time zone SHALL come from
`BALT_APPLE_ADS_TIME_ZONE`, defaulting to `UTC` when unset. The connector
MUST NOT hardcode credentials, MUST NOT mint or refresh OAuth tokens, and
SHALL raise an error naming any missing or invalid setting. The report
`timeRange.timeZone` SHALL be the resolved `UTC`/`ORTZ` value.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the account named by the ad account id

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_APPLE_ADS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Time zone defaults to UTC

- **WHEN** `BALT_APPLE_ADS_TIME_ZONE` is unset
- **THEN** report day boundaries are UTC days

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no report rows — including an empty window and a
window whose daily rows all fall outside the half-open bounds — extraction
SHALL complete successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no delivery for any entity
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: Sub-day window yields no daily row

- **WHEN** extracting a window that begins after a day's midnight and ends the same day
- **THEN** no partial-day row is synthesized and zero batches are emitted

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`event_date`
ascending, then the stream's entity id ascending) so repeated extraction of
the same window against an unchanged account produces identical batches,
regardless of chunk or page boundaries.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures, malformed JSON payloads, and the endpoint's error
envelope SHALL raise an error that includes the reported message and code
(for example, an unauthorized response for an invalid token); no partial
batches SHALL be emitted from a failed chunk or page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 Unauthorized
- **THEN** extraction raises an error including the status and the response's error message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected report JSON envelope
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
