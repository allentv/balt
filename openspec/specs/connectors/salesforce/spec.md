# connectors/salesforce Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Salesforce sObject records
from the REST query API so balt pipelines can load CRM data (accounts,
contacts, opportunities, custom objects) into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, bind them into the SOQL `WHERE` clause as ISO-8601 datetime
literals on the configured date field (`LastModifiedDate` or `CreatedDate`),
and enforce the half-open interval `[start, end)` on each record's parsed
timestamp during batch construction, regardless of literal precision.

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

The connector SHALL follow the response's query locator (`nextRecordsUrl`)
until the API reports `done: true`, so records beyond the first response
batch are still emitted.

#### Scenario: Window spanning multiple query-locator pages

- **WHEN** a window matches more records than one response batch returns
- **THEN** extraction follows every query locator and emits all matching records

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for the configured stream. Response fields that are not declared MUST NOT
appear in the output, and a declared field absent from a successful response
SHALL raise an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** Salesforce returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Configuration comes from arguments or environment

The instance URL and access token SHALL come from constructor arguments or
the `BALT_SALESFORCE_INSTANCE_URL` and `BALT_SALESFORCE_ACCESS_TOKEN`
environment variables, and the stream-to-object mapping SHALL be declared by
the constructor; the connector MUST NOT hardcode credentials or acquire OAuth
tokens itself. Missing configuration SHALL raise an error naming the missing
setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both `BALT_SALESFORCE_*` variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** credentials are passed to the constructor while the environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no instance URL or token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

### Requirement: SOQL identifiers are validated before use

Because object and date-field names are interpolated into the query string,
the object name SHALL be validated against a safe sObject identifier
pattern, and the date field SHALL be restricted to an allowlist of
`CreatedDate` and `LastModifiedDate`, before any HTTP request is issued.

#### Scenario: Invalid object name rejected before the request

- **WHEN** a configured object name contains characters outside the SOQL identifier pattern
- **THEN** the connector raises an error naming the invalid value without issuing an HTTP request

#### Scenario: Date field restricted to the allowlist

- **WHEN** a configured date field is neither `CreatedDate` nor `LastModifiedDate`
- **THEN** the connector raises an error naming the invalid value before issuing an HTTP request

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by the configured date field
ascending with `Id` as the tie-breaker so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected sessions and malformed SOQL reported
in the Salesforce error body) and malformed JSON payloads SHALL raise an
error that includes the reported error code or failure context; no partial
batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with an `INVALID_SESSION_ID` failure
- **THEN** extraction raises an error including the error code

#### Scenario: Malformed query

- **WHEN** the API rejects the query with a Salesforce error body naming the problem
- **THEN** extraction raises an error including that message and emits zero batches from the failed page

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
