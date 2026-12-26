# connectors/pardot Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Account Engagement (Pardot)
object records from the v5 sObject-style query API so balt pipelines can
load marketing data (prospects, opportunities, and other object
collections) into Iceberg, Delta, or flat files under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, bind them into the query as the documented date-filter operators
on the configured date field (`updatedAt` by default, `createdAt` when
selected), and enforce the half-open interval `[start, end)` on each
record's parsed timestamp during batch construction, regardless of literal
precision. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records dated 09:59, 10:00, 11:59, and 12:00
- **THEN** only the records at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** a record's timestamp equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow the response's `nextPageToken` until the API
returns no token, sending only the token and the declared field list with
each token request. When a full-size page returns without a token — the
API's documented record-sequence cap — the connector SHALL raise an
actionable error rather than emit a truncated window.

#### Scenario: Window spanning multiple token pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every page token and emits all matching records

#### Scenario: Token requests carry only the field list

- **WHEN** the connector follows a `nextPageToken`
- **THEN** the request contains the token and the declared fields and no filter, limit, or sort parameters

#### Scenario: Sequence cap raises instead of truncating

- **WHEN** a full-size page comes back with no page token
- **THEN** extraction raises an error identifying the record-sequence limit and emits zero truncated output

### Requirement: Streams are bound by the caller and the schema is fixed

Each stream SHALL be a caller-declared binding of a stream name to an
object collection, built on one fixed module-level record schema (`id`,
`created_at`, `updated_at`, derived `event_date`); the connector MUST NOT
introspect the instance to discover streams or columns. An extract with a
stream name that was not bound SHALL raise an error listing the bound
stream names.

#### Scenario: No instance introspection

- **WHEN** the connector is constructed with bindings for two object collections
- **THEN** `streams()` returns exactly those declared specs without contacting the API

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not bound
- **THEN** the connector raises an error listing the bound stream names

### Requirement: Projection is driven by the declared schema

The connector SHALL request exactly the fields the declared columns need
and SHALL emit exactly the fields declared by `StreamSpec.schema` for the
stream. Response fields that are not declared MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise
an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response raises with zero batches

- **WHEN** a declared field is absent from a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Object collection identifiers are validated before use

Because the object collection name is interpolated into the request path,
it SHALL be validated against a safe identifier pattern and the configured
date field SHALL be restricted to the allowlist `updatedAt` and
`createdAt` before any HTTP request is issued.

#### Scenario: Invalid collection name rejected before the request

- **WHEN** a configured object collection name contains characters outside the identifier pattern
- **THEN** the connector raises an error naming the invalid value without issuing an HTTP request

#### Scenario: Date field restricted to the allowlist

- **WHEN** a configured date field is neither `updatedAt` nor `createdAt`
- **THEN** the connector raises an error naming the invalid value before issuing an HTTP request

### Requirement: Configuration comes from arguments or environment

The access token and business unit identifier SHALL come from constructor
arguments or the `BALT_PARDOT_ACCESS_TOKEN` and
`BALT_PARDOT_BUSINESS_UNIT_ID` environment variables, and the
stream-to-collection mapping SHALL be declared by the connector's
constructor; the connector MUST NOT hardcode credentials or acquire OAuth
tokens itself. Missing configuration SHALL raise an error naming the
missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both `BALT_PARDOT_*` variables are set
- **THEN** extraction authenticates using those values and addresses the configured business unit

#### Scenario: Constructor overrides environment

- **WHEN** credentials are passed to the constructor while the environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token or business unit id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by the configured date field
ascending with `id` as the tie-breaker so repeated extraction of the same
window against an unchanged source produces identical batches, despite the
API sorting on a single field only.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected or expired bearer tokens and
invalid business unit identifiers as reported by the API), expired page
tokens, and malformed JSON payloads SHALL raise an error that includes the
reported error context; no partial batches SHALL be emitted from a failed
page.

#### Scenario: Rejected credentials

- **WHEN** the API rejects the bearer token or business unit identifier
- **THEN** extraction raises an error including the reported failure context

#### Scenario: Expired page token

- **WHEN** the API rejects a page token because it expired mid-extract
- **THEN** extraction raises an error identifying the expired token and emits zero batches from the failed page

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
