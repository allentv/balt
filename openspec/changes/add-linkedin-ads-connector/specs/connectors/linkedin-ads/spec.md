# connectors/linkedin-ads Delta Spec

## Purpose

Extract fixed-schema, window-bounded LinkedIn advertising streams (daily
campaign and creative performance from the Ad Analytics API) so balt
pipelines can load B2B ad performance into Iceberg, Delta, or flat files
under the same projection, window, idempotency, and failure obligations as
the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: the request `dateRange` SHALL be computed from `window.start` and
`window.end` (inclusive on the API side, over-fetching at most one boundary
day), and a row SHALL be emitted only when its day's UTC midnight lies in the
half-open interval `[start, end)`. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows for 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows for 2026-01-01 and 2026-01-02 are emitted

#### Scenario: Inclusive query bounds never leak into the result

- **WHEN** the inclusive `dateRange` returns a row for the window's final boundary day
- **THEN** that row is dropped when the window ends at that day's midnight

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Each stream selects its own analytics pivot

Each declared stream SHALL be served by the Ad Analytics finder with a
stream-specific `pivot`: `campaigns` uses `pivot=CAMPAIGN` and `creatives`
uses `pivot=CREATIVE`, always with `q=analytics`, `timeGranularity=DAILY`,
and an explicit `fields` projection. An extract with a stream name that was
not declared SHALL raise an error listing the declared stream names.

#### Scenario: Stream selects its pivot

- **WHEN** the `creatives` stream is extracted
- **THEN** the request carries `pivot=CREATIVE`, `timeGranularity=DAILY`, and the `creatives` stream's declared fields

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Entity identity comes from pivotValues

Each emitted row SHALL carry its entity identity from the response's
`pivotValues` (the campaign or creative URN), and the connector MUST NOT
call entity-name lookup endpoints — row granularity and identity are fixed
per stream, independent of account defaults.

#### Scenario: Entity identity comes from pivotValues

- **WHEN** a row is emitted
- **THEN** its entity URN column holds the response's `pivotValues` entry for that row

### Requirement: The capped, non-paginated response is handled honestly

Because the Ad Analytics endpoint does not paginate and caps responses at
15,000 elements, the connector SHALL issue one request per stream per
extract, SHALL raise an error — with zero batches — when a response reaches
the documented element cap (telling the operator to shorten the window), and
MUST NOT silently truncate. Days with no activity SHALL simply produce no
row; the connector MUST NOT synthesize zero-filled rows for absent days.

#### Scenario: Response reaches the element cap

- **WHEN** a response contains the maximum number of elements the endpoint returns
- **THEN** extraction raises an error advising a shorter window and emits zero batches

#### Scenario: Day with no activity produces no row

- **WHEN** the window includes a day on which the entity had no activity
- **THEN** no row is emitted for that entity on that day and the schema is unchanged

### Requirement: Projection is driven by the declared schema

Each request's `fields` list SHALL mirror exactly the fields declared by
`StreamSpec.schema` for the configured stream. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
row of a successful response SHALL raise an error identifying the stream and
the field before any batch is emitted. Metric values SHALL be emitted as the
declared Arrow types (counts as integers, cost as floating point).

#### Scenario: Source gains a field

- **WHEN** the API returns additional metric fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Configuration comes from arguments or environment

The access token, account URN, and API version SHALL come from constructor
arguments or the `BALT_LINKEDIN_ADS_ACCESS_TOKEN`,
`BALT_LINKEDIN_ADS_ACCOUNT_URN`, and `BALT_LINKEDIN_ADS_API_VERSION`
environment variables, with the version defaulting to `202601` when unset.
The connector MUST NOT hardcode credentials; missing configuration SHALL
raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the configured account URN with the configured API version

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_LINKEDIN_ADS_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: API version defaults when unset

- **WHEN** `BALT_LINKEDIN_ADS_API_VERSION` is unset
- **THEN** requests carry the default pinned version header

### Requirement: Requests are authenticated, versioned, and account-scoped

Every request SHALL carry `Authorization: Bearer`, `LinkedIn-Version`, and
`X-Restli-Protocol-Version` headers, and SHALL scope the query to the
configured sponsored account URN.

#### Scenario: Versioned, account-scoped request

- **WHEN** any extract request is issued
- **THEN** it carries the three required headers and the configured sponsored account URN in the query

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no analytics rows — including an empty window and a
window covering only inactive days — extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no activity for any entity
- **THEN** the extract completes without error and yields zero batches with the declared schema

#### Scenario: Sub-day window yields no daily row

- **WHEN** extracting a window that begins after a day's midnight and ends the same day
- **THEN** no partial-day row is synthesized and zero batches are emitted

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order (`date` ascending,
then entity URN ascending) so repeated extraction of the same window against
an unchanged account produces identical batches, regardless of response
ordering.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including 401 for invalid tokens), non-empty error
payloads, and malformed JSON SHALL raise an error that includes the reported
status and message; no partial batches SHALL be emitted from a failed
request.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 Unauthorized
- **THEN** extraction raises an error including the status and response message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with an `elements` array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
