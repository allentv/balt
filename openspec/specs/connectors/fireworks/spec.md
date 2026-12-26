# connectors/fireworks Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Fireworks AI account
billing-usage buckets from the Fireworks Gateway API so balt pipelines can load
usage and cost data into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the API as `startTime`/`endTime`, and emit a usage
bucket only when its start time lies in the half-open interval
`[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against daily buckets starting 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the buckets starting 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the buckets inside that historical window

### Requirement: Windows longer than the API limit are split

The API rejects `endTime - startTime` greater than 31 days. For a longer
window, the connector SHALL request consecutive sub-windows that each respect
the 31-day limit, jointly covering `[start, end)` without overlap, and emit
one deterministic stream.

#### Scenario: Forty-five day window

- **WHEN** extracting a 45-day window
- **THEN** the connector issues at least two requests whose sub-windows tile the window exactly and emits every bucket once

#### Scenario: Sub-window results are ordered

- **WHEN** a window is split across multiple requests
- **THEN** emitted rows are ordered by bucket start time across all sub-windows

### Requirement: Each stream requests its own usage slice

Each declared stream SHALL be served by the same billing-usage endpoint with
the `usageType` parameter and `groupBy` dimensions that define that stream, so
row granularity per stream is fixed and independent of account defaults.

#### Scenario: Stream selects its slice

- **WHEN** the dedicated-usage stream is extracted
- **THEN** the request carries the dedicated usage type and that stream's declared group-by dimensions

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
per stream. Response fields that are not declared MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise an
error identifying the stream and the field before any batch is emitted.
Numeric values the API returns as strings (token and second counts) SHALL be
emitted as the declared Arrow types.

#### Scenario: Source gains a field

- **WHEN** the API returns additional group-by keys or fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every bucket in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded int64 counts

- **WHEN** the API returns token counts as JSON strings
- **THEN** emitted batches contain int64 values matching the declared schema

### Requirement: Configuration comes from arguments or environment

API key and account id SHALL come from constructor arguments or the
`BALT_FIREWORKS_API_KEY` and `BALT_FIREWORKS_ACCOUNT_ID` environment
variables; the connector MUST NOT hardcode credentials. Missing configuration
SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while `BALT_FIREWORKS_API_KEY` is also set
- **THEN** the constructor key is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no API key in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no usage buckets, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no usage
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (bucket start time,
then the stream's declared group-by dimensions) so repeated extraction of the
same window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, requests rejected
for exceeding the 31-day limit, and malformed JSON payloads SHALL raise an
error that includes the HTTP status or failure context; no partial batches
SHALL be emitted from a failed request.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
