# connectors/zuora-billing Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Zuora Billing objects
(invoices first) from the Zuora REST API so balt pipelines can load billing
data into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and express them as `filter[]=updateddate.GE:<start>` and
`filter[]=updateddate.LT:<end>`, selecting records with `updatedDate` in the
half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against invoices updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the invoices updated at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the invoices updated inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `nextPage` cursors (passed back as `cursor`) until
the response omits `nextPage`, so records beyond the first page are still
emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every cursor and emits all matching records in the declared order

### Requirement: Projection is driven by the declared schema

The connector SHALL request exactly the fields declared by `StreamSpec.schema`
via `fields[]` and emit exactly those columns. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
successful response SHALL raise an error identifying the stream and the field
before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the tenant has custom fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `dueDate`) is present in the response structure but null for some invoices
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

OAuth client id, client secret, and host SHALL come from constructor arguments
or the `BALT_ZUORA_CLIENT_ID`, `BALT_ZUORA_CLIENT_SECRET`, and `BALT_ZUORA_HOST`
environment variables; the connector MUST NOT hardcode credentials. Missing
configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the environment variables are set
- **THEN** extraction obtains a bearer token using those values

#### Scenario: Constructor overrides environment

- **WHEN** a client secret is passed to the constructor while `BALT_ZUORA_CLIENT_SECRET` is also set
- **THEN** the constructor secret is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no client id in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching invoices
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by `updatedDate` ascending with a
stable tie-breaker on id, so repeated extraction of the same window against an
unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, and malformed
JSON payloads SHALL raise an error that includes the HTTP status, Zuora
response reasons, or parse failure context; no partial batches SHALL be
emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** Zuora responds with 401 to the object query
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
