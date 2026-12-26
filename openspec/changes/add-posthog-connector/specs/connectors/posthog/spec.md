# connectors/posthog Delta Spec

## Purpose

Extract fixed-schema, window-bounded event and active-user streams from
PostHog's Query API so balt pipelines can load product analytics into
Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: every query predicate SHALL be built from literal UTC bounds
derived from the window, and every returned row SHALL be re-filtered
client-side so only rows whose `timestamp` lies in the half-open interval
`[start, end)` are emitted. The connector MUST NOT use `now()`, relative
intervals, or wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against events timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the events at 10:00 and 11:59 are emitted

#### Scenario: Query predicate and client filter agree

- **WHEN** the server returns rows outside the window (predicate rounding or instance-timezone effects)
- **THEN** those rows are dropped before any batch is emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the events inside that historical window

### Requirement: Keyset pagination emits the whole window exactly once

The `events` stream SHALL paginate with a keyset cursor on `timestamp`
(ordering ascending, with a stable tiebreak) rather than `OFFSET`, which
the API rejects for personal API keys, and SHALL continue until a page
returns fewer rows than requested. Rows sharing the page-boundary
timestamp SHALL be deduplicated by `uuid`, so every in-window event is
emitted exactly once.

#### Scenario: Window spanning multiple pages

- **WHEN** the window contains more events than one page returns
- **THEN** pages are fetched by advancing the cursor and every event is emitted exactly once

#### Scenario: Events sharing the boundary timestamp

- **WHEN** several events share the exact timestamp at a page boundary
- **THEN** each is emitted exactly once after deduplication

### Requirement: The connector exposes an events stream and a daily active-user stream

`streams()` SHALL return exactly the streams `events` and `active_users`.
`events` SHALL carry `event_date`, `timestamp`, `uuid`, `event`,
`distinct_id`, nullable `session_id`, and `properties`; `active_users`
SHALL carry `event_date` and `active_users` (the count of distinct users
per day). `active_users` rows SHALL be selected by day: a day is emitted
only when its UTC midnight lies in `[start, end)`.

#### Scenario: Declared streams

- **WHEN** the connector's streams are listed
- **THEN** exactly `events` and `active_users` are returned with their declared columns

#### Scenario: Active users are windowed by day

- **WHEN** extracting `active_users` with a window covering exactly two UTC days
- **THEN** exactly those two days' rows are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by the declared schema

The selected columns SHALL mirror exactly the fields declared by the
stream's `StreamSpec`. Response fields that are not declared MUST NOT
appear in the output, a declared field absent from a returned row SHALL
raise an error identifying the stream and the field before any batch is
emitted, and `session_id` SHALL be NULL when the event carries no
`$session_id`.

#### Scenario: Source gains a field

- **WHEN** the query response contains columns beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared column is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Event without a session id

- **WHEN** an event carries no `$session_id`
- **THEN** the emitted row has `session_id` NULL

### Requirement: Configuration comes from arguments or environment

The personal API key and project id SHALL come from constructor arguments
or the `BALT_POSTHOG_API_KEY` and `BALT_POSTHOG_PROJECT_ID` environment
variables; the host SHALL come from a constructor argument or
`BALT_POSTHOG_HOST`, defaulting to `https://us.i.posthog.com` when unset.
Missing required configuration SHALL raise an error naming the missing
setting.

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while `BALT_POSTHOG_API_KEY` is also set
- **THEN** the constructor key is used

#### Scenario: Regional or self-hosted host

- **WHEN** `BALT_POSTHOG_HOST` names an EU Cloud or self-hosted instance
- **THEN** queries are sent to that host instead of the default

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no project id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Requests authenticate with Bearer token

Every request SHALL authenticate with `Authorization: Bearer` using a
personal API key carrying query-read permission, and the connector MUST
NOT hardcode credentials.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the required environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the configured project

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no events for the project
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Emission order is deterministic

The `events` stream SHALL emit rows ordered by `timestamp` ascending then
`uuid` ascending, and `active_users` by `event_date` ascending, so repeated
extraction of the same window against an unchanged source produces
identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: Query API failures raise actionable errors

Authentication and authorization failures (HTTP 401/403, including a key
missing query-read permission), rejected queries (HTTP 400), rate-limit
rejections (HTTP 429), non-completed query statuses, and malformed
response payloads SHALL raise an error including the HTTP status or the
API's reported error detail; no partial batches SHALL be emitted from a
failed response.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 or 403 carrying an error body
- **THEN** extraction raises an error including the status and the reported message

#### Scenario: Query rejected

- **WHEN** the API responds with 400 for an invalid query
- **THEN** extraction raises an error including the status and the response detail

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body without the expected results structure
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
