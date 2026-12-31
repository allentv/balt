# connectors/facebook-marketing Delta Spec

## Purpose

Extract fixed-schema, window-bounded Meta marketing object-metadata streams
(custom audiences, ad sets, and creative usage) from the Graph API so balt
pipelines can load ad-account structure into Iceberg, Delta, or flat files —
deliberately separate from the archived `connectors/facebook-ads` capability,
which owns the daily insights streams.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and emit an object only when its creation timestamp lies in the
half-open interval `[start, end)`: `custom_audiences` rows key on
`time_created`, `ad_sets` rows on `created_time`, and `creatives` rows on the
owning ad's `created_time`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against objects created at 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the objects created on 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Boundary instants are half-open

- **WHEN** an object's creation timestamp equals `window.start`
- **THEN** it is emitted; an object whose creation timestamp equals `window.end` is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the objects created inside that historical window

### Requirement: Each stream selects its own Graph edge

Each declared stream SHALL be served by its own edge and creation-time
field: `custom_audiences` reads `/act_<id>/customaudiences` keyed on
`time_created`, `ad_sets` reads `/act_<id>/adsets` keyed on `created_time`,
and `creatives` reads `/act_<id>/ads` keyed on the ad's `created_time`. An
extract with a stream name that was not declared SHALL raise an error
listing the declared stream names.

#### Scenario: Stream selects its edge

- **WHEN** the `ad_sets` stream is extracted
- **THEN** the request goes to the ad sets edge with that stream's declared fields

#### Scenario: The insights endpoint is never called

- **WHEN** any stream is extracted
- **THEN** no request reaches an insights endpoint — performance metrics belong to `connectors/facebook-ads`

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Creatives are windowed through their owning ad

Because the `AdCreative` object exposes no creation time of its own, the
`creatives` stream SHALL key on the owning ad's `created_time`, and each
emitted row SHALL carry that timestamp as its window column.

#### Scenario: Creatives are windowed through their owning ad

- **WHEN** the `creatives` stream is extracted
- **THEN** each emitted row carries the owning ad's creation timestamp as its window column

### Requirement: Pagination covers the entire scan

The connector SHALL follow `paging.next` until it is absent, so objects
beyond the first page are still filtered and emitted, and a failure on any
page SHALL abort the extraction rather than emit the pages collected so far.

#### Scenario: Scan spanning multiple pages

- **WHEN** the window's objects span more pages than one request returns
- **THEN** extraction follows every `paging.next` link and emits all matching objects

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

Each request's `fields` list SHALL mirror exactly the fields declared by
`StreamSpec.schema` for the configured stream. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
row of a successful response SHALL raise an error identifying the stream and
the field before any batch is emitted. Creation timestamps encoded as epoch
seconds or ISO strings SHALL be emitted as the declared tz-aware UTC
timestamp type.

#### Scenario: Source gains a field

- **WHEN** the API returns additional object fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Mixed timestamp encodings

- **WHEN** one stream reports creation time as epoch seconds and another as an ISO 8601 string
- **THEN** emitted batches carry tz-aware UTC timestamps matching the declared schema

### Requirement: Configuration comes from arguments or environment

The access token and ad account id SHALL come from constructor arguments or
the `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN` and
`BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID` environment variables, and the Graph
API version SHALL be pinned by the connector. The connector MUST NOT
hardcode credentials, MUST NOT mint or refresh OAuth tokens, and SHALL raise
an error naming any missing setting. The account id SHALL be normalized
(with or without the `act_` prefix) before use in edge paths.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against `/act_<account>/<edge>`

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no objects — including an empty window and a window
whose objects all fall outside the half-open bounds — extraction SHALL
complete successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window in which no object was created
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: Objects exist outside the window only

- **WHEN** the account holds objects but none were created inside the window
- **THEN** zero batches are emitted with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`event_date`
ascending, then entity id ascending) so repeated extraction of the same
window against an unchanged account produces identical batches, regardless
of page ordering.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Graph API error objects (including `OAuthException` code 190 for invalid or
expired tokens and permission errors), HTTP-level failures, and malformed
JSON payloads SHALL raise an error that includes the reported message and
code; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with an error object of type `OAuthException` and code 190
- **THEN** extraction raises an error including the code and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with a `data` array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
