# connectors/amplitude Delta Spec

## Purpose

Extract fixed-schema, window-bounded raw event streams from Amplitude's
Export API so balt pipelines can load product analytics events into
Iceberg, Delta, or flat files under the same projection, window,
idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: it SHALL request consecutive inclusive UTC hour slices covering
`[window.start, window.end)` and emit an event only when its
`server_upload_time` lies in the half-open interval `[start, end)`. The
connector MUST NOT read wall-clock time when deriving window bounds, and
the `event_time` column MAY lie outside the window because the Export API
selects slices by upload time.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:30, 12:00)` against events uploaded at 10:29, 10:30, 11:59, and 12:00
- **THEN** only the events uploaded at 10:30 and 11:59 are emitted

#### Scenario: Hour slice granularity is trimmed by the connector

- **WHEN** the window covers part of an hour whose export slice also contains events outside the window
- **THEN** the events outside `[start, end)` are dropped before any batch is emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the events inside that historical window

### Requirement: Hour slices without export data are empty, not errors

An hour slice for which the Export API reports no export files (HTTP 404)
SHALL be treated as containing zero events, so windows with no data —
including recent hours whose export has not been built yet — complete
successfully; a later rerun of the same window MAY then find the data.

#### Scenario: 404 for an hour with no data

- **WHEN** the API returns 404 for a requested hour slice inside the window
- **THEN** extraction continues with the remaining slices and treats that hour as empty

#### Scenario: Window made only of empty hours

- **WHEN** every requested hour slice returns no export data
- **THEN** the extract completes and yields zero batches with the declared schema

### Requirement: The ZIP archive is read completely or not at all

A successful response SHALL be validated as a ZIP archive, and every
gzip-compressed file inside it SHALL be parsed line by line as JSON events.
A malformed archive, corrupt gzip member, or malformed JSON line SHALL
raise an error describing the failure with zero batches emitted.

#### Scenario: Multi-file archive

- **WHEN** the ZIP contains more than one gzip-compressed JSONL file
- **THEN** every file is parsed and every event line is considered for emission exactly once

#### Scenario: Corrupt payload

- **WHEN** a response body is not a valid ZIP archive or contains a malformed JSON line
- **THEN** extraction raises an error describing the failure and emits zero batches

### Requirement: Projection is driven by the declared schema

Only the declared columns SHALL appear in the output: `event_time`,
`server_upload_time` (tz-aware UTC), `event_name`, `user_id`, `device_id`,
`uuid`, `session_id`, `platform`, `event_properties`, `user_properties`,
`insert_id`, and the derived `event_date`. A declared field that the API
documents as always present but that is absent from an event SHALL raise
naming the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** exported events carry keys beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Always-present field missing raises with zero batches

- **WHEN** an event lacks a field the API documents as always present
- **THEN** extraction raises naming the stream and the field and emits zero batches

### Requirement: Documented-optional fields map to NULL

Documented-optional fields (`user_id`, `device_id`, `uuid`) SHALL be NULL
when absent from an event, and `session_id` values of `-1` SHALL map to
NULL.

#### Scenario: Documented-optional field absent

- **WHEN** an event carries no `user_id`
- **THEN** the emitted row has `user_id` NULL

#### Scenario: Placeholder session id maps to NULL

- **WHEN** an event carries `session_id` of `-1`
- **THEN** the emitted row has `session_id` NULL

### Requirement: Configuration comes from arguments or environment

The API key and secret key SHALL come from constructor arguments or the
`BALT_AMPLITUDE_API_KEY` and `BALT_AMPLITUDE_SECRET_KEY` environment
variables; the host SHALL come from a constructor argument or
`BALT_AMPLITUDE_HOST`, defaulting to `https://amplitude.com` when unset.
Missing required configuration SHALL raise an error naming the missing
setting.

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while `BALT_AMPLITUDE_API_KEY` is also set
- **THEN** the constructor key is used

#### Scenario: Regional host

- **WHEN** `BALT_AMPLITUDE_HOST` names the EU endpoint
- **THEN** export requests are sent to that host instead of the default

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no secret key in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Requests authenticate with HTTP Basic auth

Every request SHALL authenticate with HTTP Basic auth using the API key as
username and the secret key as password, and the connector MUST NOT
hardcode credentials.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the required environment variables are set
- **THEN** extraction authenticates with HTTP Basic auth built from those variables

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no events, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window whose hour slices contain no events
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Emission order is deterministic

The connector SHALL emit events in a stable total order —
`server_upload_time` ascending, then `event_time`, `event_name`,
`insert_id`, and `uuid` ascending — so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication failures (HTTP 401/403), malformed requests (HTTP 400),
rate-limit rejections (HTTP 429), server errors, and unexpected payloads
SHALL raise an error that includes the HTTP status and the response's error
detail; no partial batches SHALL be emitted from a failed response. The
connector MUST NOT silently retry rate limits — the orchestrator retries
the window idempotently.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 or 403
- **THEN** extraction raises an error including the status and the response detail

#### Scenario: Rate limited

- **WHEN** the API responds with 429
- **THEN** extraction raises an error including the status rather than retrying in place
