# connectors/gong Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Gong call metadata from the
Gong Public API so balt pipelines can load conversation records into Iceberg,
Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to `GET /v2/calls` as `fromDateTime`/`toDateTime`, and
enforce the half-open interval `[start, end)` on each call's `started`
timestamp during batch construction, regardless of the API's boundary
handling.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against calls started at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the calls at 10:00 and 11:59 are emitted

#### Scenario: Boundary calls are decided by the connector

- **WHEN** the API returns a call whose `started` timestamp equals the window start or the window end
- **THEN** the call at the start is emitted and the call at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the calls inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `records.cursor` pagination — re-sending the same
request with the returned cursor — until the response omits the cursor, so
calls beyond the first 100-row page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more calls than one page returns
- **THEN** extraction follows every cursor and emits all matching calls

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** Gong returns additional call fields beyond those declared (Gong documents that it may add fields at any time)
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every call in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `scheduled`) is present in the response structure but absent from some calls
- **THEN** extraction succeeds and those calls emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The base URL, access key, and access key secret SHALL come from constructor
arguments or the `BALT_GONG_BASE_URL`, `BALT_GONG_ACCESS_KEY`, and
`BALT_GONG_ACCESS_KEY_SECRET` environment variables, and the connector MUST
NOT hardcode credentials. Missing configuration SHALL raise an error naming
the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the three `BALT_GONG_*` variables are set
- **THEN** extraction authenticates with `Authorization: Basic base64(accessKey:accessKeySecret)` against the configured base URL

#### Scenario: Constructor overrides environment

- **WHEN** an access key secret is passed to the constructor while `BALT_GONG_ACCESS_KEY_SECRET` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no base URL, key, or secret in arguments or environment
- **THEN** extraction raises an error naming the missing `BALT_GONG_*` setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no calls, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches — including when the API reports the empty result with
HTTP `404` as documented for `/v2/calls`.

#### Scenario: Empty window via successful response

- **WHEN** extracting a window containing no calls and the API returns 200 with an empty `calls` array
- **THEN** the extract completes and yields zero batches with the declared schema

#### Scenario: Empty window via 404

- **WHEN** extracting a window containing no calls and the API responds 404 ("No calls match the request")
- **THEN** the extract completes and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Because the API's page order is not part of its contract, the connector SHALL
emit calls ordered by `started` ascending with `call_id` as the tie-breaker
so repeated extraction of the same window against an unchanged source
produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including `400` invalid parameter or expired cursor,
`401` invalid credentials, `429` rate limit, `500`), and malformed JSON
payloads SHALL raise an error that includes the status, endpoint, and the
response's `errors`/`requestId` context; no partial batches SHALL be emitted
from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds 401 with an error body naming the missing scope or invalid key
- **THEN** extraction raises an error including the status and reported error messages

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
