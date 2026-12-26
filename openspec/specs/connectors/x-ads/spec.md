# connectors/x-ads Specification

## Purpose

Extracts fixed-schema, window-bounded streams of X Ads campaign and
promoted-tweet performance metrics from the X Ads API so balt pipelines can
load ad performance into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, snap them outward to the whole hours the endpoint requires, pass
them as `start_time`/`end_time`, and emit a metric bucket only when its start
timestamp lies in the half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[13:30, 15:30)` requesting hourly buckets at 13:00, 14:00, and 15:00
- **THEN** the buckets starting at 14:00 and 15:00 are emitted and the bucket starting at 13:00 is dropped

#### Scenario: Day-aligned window covers exactly its hours

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-02T00:00Z)`
- **THEN** the 24 hourly buckets of 2026-01-01 are requested and emitted, and no bucket outside the window is emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the buckets inside that historical window

### Requirement: Windows longer than the API limit are split

The synchronous analytics endpoint rejects time ranges longer than 7 days.
For a longer window, the connector SHALL request consecutive sub-windows that
each respect the 7-day limit, jointly covering `[start, end)` without overlap,
and emit one deterministic stream.

#### Scenario: Forty-five day window

- **WHEN** extracting a 45-day window
- **THEN** the connector issues sub-windows whose hour bounds tile the window exactly and emits every bucket once

#### Scenario: Sub-window results are ordered

- **WHEN** a window is split across multiple requests
- **THEN** emitted rows are ordered by bucket start time across all sub-windows

### Requirement: Entity ids are discovered per window

Because the analytics endpoint requires `entity_ids` (at most 20 per
request), the connector SHALL discover ids for the window through the
`active_entities` endpoint for the stream's entity type, sort them
deterministically, and request stats in chunks of at most 20 ids so every
active entity in the window is covered exactly once.

#### Scenario: Discovery feeds the stats requests

- **WHEN** active-entities discovery returns ids for the window
- **THEN** stats requests carry those ids in sorted order, chunked to at most 20, and each entity's rows are emitted exactly once

#### Scenario: No active entities

- **WHEN** discovery returns no entity ids for the window
- **THEN** extraction completes without issuing stats requests and yields zero batches with the declared schema

### Requirement: Projection is driven by the declared schema

Each stream SHALL request a fixed metric-group set and emit exactly the
fields declared by `StreamSpec.schema`. Response metric keys that are not
declared MUST NOT appear in the output, and a declared metric key absent from
a successful response SHALL raise an error identifying the stream and the
field before any batch is emitted. Metric arrays SHALL align to the requested
bucket timestamps; an entity with a null metric value for a bucket emits NULL
for that column rather than a fabricated zero.

#### Scenario: Source gains a field

- **WHEN** the API returns additional metrics beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared metric key is absent from an entity's metrics in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Metric value is null

- **WHEN** the API returns null for a declared metric of an entity that did not serve in a bucket
- **THEN** extraction succeeds and that column emits NULL for the bucket

### Requirement: Configuration comes from arguments or environment

The access token and account id SHALL come from constructor arguments or the
`BALT_X_ADS_ACCESS_TOKEN` and `BALT_X_ADS_ACCOUNT_ID` environment variables;
the connector MUST NOT hardcode credentials. Missing configuration SHALL raise
an error naming the missing setting. The OAuth access token is acquired
outside the connector.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the configured account path

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_X_ADS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no account id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no buckets, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window in which no entity served
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (entity id ascending,
then bucket start time ascending) so repeated extraction of the same window
against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

The endpoint's `errors` array, HTTP-level failures (including 429 rate limits
whose `x-rate-limit-reset` header and 503 responses whose `retry-after` header
SHALL be surfaced in the error), and malformed JSON or misaligned metric
arrays SHALL raise an error that includes the reported messages or failure
context; no partial batches SHALL be emitted from a failed request.

#### Scenario: Rejected credentials

- **WHEN** the API responds with an errors array containing an authentication failure
- **THEN** extraction raises an error including the reported message

#### Scenario: Rate limited

- **WHEN** the API responds with 429 and an `x-rate-limit-reset` header
- **THEN** extraction raises an error including the status and the reset header value

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected stats structure, or a metric array whose length does not match the requested buckets
- **THEN** extraction raises an error describing the misalignment instead of emitting batches
