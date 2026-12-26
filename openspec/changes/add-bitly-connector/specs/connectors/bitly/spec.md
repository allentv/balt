# connectors/bitly Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Bitly group click summaries
and short links from the Bitly v4 API so balt pipelines can load link
inventories and daily click performance into Iceberg, Delta, or flat files
under the same projection, window, idempotency, and failure obligations as
the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: request bounds for both streams SHALL be computed from
`window.start`/`window.end` only, and the connector MUST NOT read wall-clock
time when deriving window bounds. Because the group clicks endpoint defaults
`unit_reference` to the current time, the connector SHALL always set
`unit_reference` explicitly from the window.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against click days 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows for 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Click request never defaults to now

- **WHEN** extracting a window that ended in the past
- **THEN** the clicks request carries `unit_reference` derived from `window.end`, not the current time

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Click rows are selected by exact half-open filtering on their day

Clicks rows are day-granularity buckets (`unit=day`); the request SHALL use
inclusive day bounds derived from the window (over-fetching at most the
boundary days), and a row SHALL be emitted only when its bucket day,
interpreted as UTC midnight, lies in the half-open interval `[start, end)`.
The connector MUST NOT fabricate sub-day rows.

#### Scenario: Inclusive query bounds never leak into the result

- **WHEN** the day range returns the window's end day because the request bounds are inclusive
- **THEN** the end day's row is dropped when the window ends at that day's midnight

#### Scenario: Sub-day window selects by row timestamp

- **WHEN** extracting with a window that starts mid-day and ends the same day
- **THEN** the daily row whose day precedes the window is not emitted, and no partial-day row is synthesized

#### Scenario: Window fully inside one day yields zero rows

- **WHEN** extracting with a window that starts and ends within the same UTC day
- **THEN** the extract yields zero rows without error, because no day bucket's midnight falls inside the window

### Requirement: Each declared stream reads its own endpoint

The `clicks` stream SHALL be served by `GET /v4/groups/{group_guid}/clicks`
with `unit=day`, and the `links` stream SHALL be served by
`GET /v4/groups/{group_guid}/bitlinks`. An extract with a stream name that
was not declared SHALL raise an error listing the declared stream names.

#### Scenario: Stream selects its endpoint

- **WHEN** the `links` stream is extracted
- **THEN** the request targets the group bitlinks endpoint and not the clicks endpoint

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination covers the entire link list

The connector SHALL follow the bitlinks response's
`pagination.search_after` token until no further token is returned, so links
beyond the first page are still emitted, and a failure on any later page
SHALL abort the extraction with zero batches rather than emit the pages
collected so far.

#### Scenario: Window spanning multiple pages

- **WHEN** the group's links span more than one page
- **THEN** extraction follows every `search_after` token and emits every in-window link exactly once

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

The connector SHALL parse only the fields declared by `StreamSpec.schema`
for the configured stream: undeclared response fields MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise
an error identifying the stream and the field before any batch is emitted.
Click rows SHALL parse the bucket day from the leading `YYYY-MM-DD` of the
row's `ts` value, raising on a value that does not carry one.

#### Scenario: Source gains a field

- **WHEN** the API returns link or click fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Malformed bucket timestamp

- **WHEN** a click row's `ts` does not begin with a parseable `YYYY-MM-DD`
- **THEN** extraction raises an actionable error and emits zero batches

### Requirement: Configuration comes from arguments or environment

The access token and group guid SHALL come from constructor arguments or the
`BALT_BITLY_ACCESS_TOKEN` and `BALT_BITLY_GROUP_GUID` environment variables;
the connector MUST NOT hardcode credentials. Missing configuration SHALL
raise an error naming the missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the configured group's endpoints

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_BITLY_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows — including a window with no click buckets
and a window in which no link was created — extraction SHALL complete
successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no in-window rows for the stream
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order — clicks by ascending
day, links by ascending (`created_at`, `id`) — so repeated extraction of the
same window against an unchanged source produces identical batches in the
same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures, Bitly error payloads (carrying `message`/`description`),
and malformed JSON bodies SHALL raise an error that includes the status,
endpoint, and reported message; no partial batches SHALL be emitted from a
failed page, and plan-gated reports (HTTP 402) SHALL surface their status
rather than return partial data.

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 401 and an error message
- **THEN** extraction raises an error including the status and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON structure
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
