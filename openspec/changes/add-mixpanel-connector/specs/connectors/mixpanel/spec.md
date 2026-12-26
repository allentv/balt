# connectors/mixpanel Delta Spec

## Purpose

Extract fixed-schema, window-bounded raw event streams from Mixpanel's Raw
Event Export API so balt pipelines can load product analytics events into
Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: it SHALL request an inclusive `from_date`/`to_date` day range
derived from the window (over-fetching the boundary days) and emit an event
only when its `time` — parsed from the millisecond epoch timestamp with
`time_in_ms=true` and converted to tz-aware UTC — lies in the half-open
interval `[start, end)`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against events timestamped 09:59, 10:00, 11:59, and 12:00 on the same day
- **THEN** only the events at 10:00 and 11:59 are emitted

#### Scenario: Boundary days are trimmed by the connector

- **WHEN** the inclusive day range returns events on the first or last day of the window
- **THEN** only events whose `time` lies inside `[start, end)` are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the events inside that historical window

### Requirement: The JSONL response is read completely or not at all

The response SHALL be parsed line by line as one JSON event per line, and
every line SHALL be considered for emission. A malformed line or a body
that is not valid JSONL SHALL raise an error describing the failure with
zero batches emitted.

#### Scenario: Multi-line response

- **WHEN** the response contains many JSONL event lines
- **THEN** every line is parsed and considered exactly once

#### Scenario: Malformed line

- **WHEN** the response contains a line that is not a JSON object
- **THEN** extraction raises an error describing the failure and emits zero batches

### Requirement: Projection is driven by the declared schema

Only the declared columns SHALL appear in the output: `event`, `time`
(tz-aware UTC), `distinct_id`, `insert_id`, `session_id` (nullable),
`properties` (compact JSON), and the derived `event_date`. Timestamps
SHALL be requested in milliseconds so `time` is exact. Undeclared source
fields MUST NOT appear in the output, and a declared top-level field
absent from an exported event SHALL raise naming the stream and the field
before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** exported events carry properties beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing raises with zero batches

- **WHEN** an exported event lacks a declared top-level field such as `distinct_id`
- **THEN** extraction raises naming the stream and the field and emits zero batches

### Requirement: Configuration comes from arguments or environment

The service-account username, secret, and project id SHALL come from
constructor arguments or the `BALT_MIXPANEL_USERNAME`,
`BALT_MIXPANEL_SECRET`, and `BALT_MIXPANEL_PROJECT_ID` environment
variables; the host SHALL come from a constructor argument or
`BALT_MIXPANEL_HOST`, defaulting to `https://data.mixpanel.com` when
unset. Missing required configuration SHALL raise an error naming the
missing setting.

#### Scenario: Constructor overrides environment

- **WHEN** a secret is passed to the constructor while `BALT_MIXPANEL_SECRET` is also set
- **THEN** the constructor value is used

#### Scenario: Regional host

- **WHEN** `BALT_MIXPANEL_HOST` names the EU data-residency endpoint
- **THEN** export requests are sent to that host instead of the default

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no project id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Session id is optional

`$session_id` is documented as optional: an event without one SHALL emit
`session_id` NULL.

#### Scenario: Session id absent

- **WHEN** an event carries no `$session_id` property
- **THEN** the emitted row has `session_id` NULL

### Requirement: Requests authenticate with HTTP Basic auth

Every request SHALL authenticate with HTTP Basic auth and carry the
`project_id` query parameter, and the connector MUST NOT hardcode
credentials.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the required environment variables are set
- **THEN** extraction authenticates with HTTP Basic auth and the configured project id

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no events, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window whose day range contains no events
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Emission order is deterministic

The connector SHALL emit events in a stable total order — `time`
ascending, then `insert_id`, `event`, and `distinct_id` ascending — so
repeated extraction of the same window against an unchanged source produces
identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication failures (HTTP 401/403), malformed requests (HTTP 400),
rate-limit rejections (HTTP 429), server errors, and malformed JSON
payloads SHALL raise an error that includes the HTTP status and the
response's error detail; no partial batches SHALL be emitted from a failed
response.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 or 403 carrying an error body
- **THEN** extraction raises an error including the status and the reported message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not valid JSONL
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
