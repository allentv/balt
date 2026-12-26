# connectors/hibob Specification

## Purpose

Extracts fixed-schema, window-bounded streams of HiBob time-off request
changes from Bob's public REST API so balt pipelines can load HR change
history into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to `GET /timeoff/requests/changes` as `since`/`to` with
`includePending=true`, and enforce the half-open interval `[start, end)` on
each change's `createdOn` timestamp during batch construction, regardless of
the API's boundary handling.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against changes with `createdOn` at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the changes at 10:00 and 11:59 are emitted

#### Scenario: Boundary changes are decided by the connector

- **WHEN** the API returns a change whose `createdOn` equals the window start or the window end
- **THEN** the change at the start is emitted and the change at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the changes inside that historical window

#### Scenario: Windows wider than the API's 6-month range are rejected

- **WHEN** extracting a window spanning more than six months
- **THEN** extraction raises an error explaining the API's `since`/`to` range limit before any batch is emitted

### Requirement: The entire window is read in one pass

The endpoint returns one complete `changes` array per request with no
pagination; the connector SHALL read that single response and emit every
record inside the window.

#### Scenario: Large but single-response window

- **WHEN** a window matches many changes returned in one response
- **THEN** extraction emits all matching changes without issuing paged follow-ups

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** HiBob returns additional change fields beyond those declared (such as the nested `durations` array)
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every change in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `change_reason`) is present in the response structure but absent from some changes
- **THEN** extraction succeeds and those changes emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The service-user ID and token SHALL come from constructor arguments or the
`BALT_HIBOB_SERVICE_USER_ID` and `BALT_HIBOB_SERVICE_TOKEN` environment
variables, the base URL from a constructor argument or `BALT_HIBOB_BASE_URL`
(defaulting to `https://api.hibob.com/v1`), and the connector MUST NOT
hardcode credentials. Missing configuration SHALL raise an error naming the
missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both `BALT_HIBOB_*` credential variables are set
- **THEN** extraction authenticates with `Authorization: Basic base64(serviceUserId:serviceToken)`

#### Scenario: Constructor overrides environment

- **WHEN** a service token is passed to the constructor while `BALT_HIBOB_SERVICE_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no service-user ID or token in arguments or environment
- **THEN** extraction raises an error naming the missing `BALT_HIBOB_*` setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no changes, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no changes and the API returns `{"changes": []}`
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit changes ordered by `createdOn` ascending with
`request_id` and `change_type` as tie-breakers so repeated extraction of the
same window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP failures (including `400` for a malformed or >6-month `since`/`to`
range, `401` invalid credentials, `429` rate limiting), connection failures,
and malformed JSON payloads SHALL raise an error that includes the status,
endpoint, and response context; no partial batches SHALL be emitted from a
failed request.

#### Scenario: Rejected credentials

- **WHEN** the API responds 401 for an invalid service-user token
- **THEN** extraction raises an error including the status and response context

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with a `changes` array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
