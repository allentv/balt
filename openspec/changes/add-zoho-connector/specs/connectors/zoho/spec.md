# connectors/zoho Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Zoho CRM module records
from the V8 REST API so balt pipelines can load CRM data (leads, contacts,
accounts, deals, custom modules) into Iceberg, Delta, or flat files under
the same projection, window, idempotency, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, bind them into the criteria search as datetime predicates on the
configured date field (`Modified_Time` by default, `Created_Time` when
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

### Requirement: Pagination and search parameters cover the entire window

The connector SHALL paginate the criteria search with `per_page`/`page`
until the API reports no further records, and SHALL request records in
every state the module can hold (including unapproved and converted
records) so the window is complete rather than filtered by undocumented
defaults.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every page and emits all matching records

#### Scenario: Unapproved and converted records are not hidden

- **WHEN** the matched records include unapproved or converted records
- **THEN** they are included in the extracted stream

### Requirement: Windows beyond the search record cap are not truncated

Because a single criteria search is limited to 2,000 records, a window
whose search hits that limit SHALL be bisected on the configured date
field into gap-free sub-windows that are searched independently, and this
shall repeat until every sub-window completes; records returned by more
than one sub-window SHALL be deduplicated by `id`. A sub-window that still
hits the limit and can no longer shrink SHALL raise an actionable error
instead of emitting a truncated stream.

#### Scenario: Dense window is fully extracted

- **WHEN** a window matches more than 2,000 records
- **THEN** the window is bisected until every sub-window completes and every in-window record is emitted exactly once

#### Scenario: Unsplittable sub-window raises instead of truncating

- **WHEN** a sub-window that can no longer be split still exceeds the record cap
- **THEN** extraction raises an actionable error and emits zero batches

### Requirement: Streams are bound by the caller and the schema is fixed

Each stream SHALL be a caller-declared binding of a stream name to a
module API name, built on one fixed module-level record schema (`id`,
`created_time`, `modified_time`, derived `event_date`); the connector MUST
NOT introspect the instance to discover modules or fields. An extract with
a stream name that was not bound SHALL raise an error listing the bound
stream names.

#### Scenario: No instance introspection

- **WHEN** the connector is constructed with bindings for two modules
- **THEN** `streams()` returns exactly those declared specs without contacting the API

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not bound
- **THEN** the connector raises an error listing the bound stream names

### Requirement: Projection is driven by the declared schema

The connector SHALL request only what the declared columns need and SHALL
emit exactly the fields declared by `StreamSpec.schema` for the stream.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional module fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response raises with zero batches

- **WHEN** a declared field is absent from every record of a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: Module identifiers are validated before use

Because the module API name is interpolated into the request path and the
date field into the criteria string, the module name SHALL be validated
against a safe identifier pattern and the date field SHALL be restricted
to the allowlist `Modified_Time` and `Created_Time` before any HTTP
request is issued.

#### Scenario: Invalid module name rejected before the request

- **WHEN** a configured module API name contains characters outside the identifier pattern
- **THEN** the connector raises an error naming the invalid value without issuing an HTTP request

#### Scenario: Date field restricted to the allowlist

- **WHEN** a configured date field is neither `Modified_Time` nor `Created_Time`
- **THEN** the connector raises an error naming the invalid value before issuing an HTTP request

### Requirement: Configuration comes from arguments or environment

The API domain and access token SHALL come from constructor arguments or
the `BALT_ZOHO_API_DOMAIN` and `BALT_ZOHO_ACCESS_TOKEN` environment
variables; the domain SHALL default to `https://www.zohoapis.com`, the
stream-to-module mapping SHALL be declared by the constructor, and
missing token configuration SHALL raise an error naming the missing
setting.

#### Scenario: Regional datacenter domain provided via environment

- **WHEN** `BALT_ZOHO_API_DOMAIN` names a regional domain and the token is set
- **THEN** extraction issues its requests against that domain

#### Scenario: Default domain used when none is configured

- **WHEN** the connector is constructed without `api_domain` and without `BALT_ZOHO_API_DOMAIN`
- **THEN** requests target `https://www.zohoapis.com`

#### Scenario: Constructor overrides environment

- **WHEN** `api_domain` or `access_token` are passed to the constructor while the environment variables are also set
- **THEN** the constructor values are used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records — including the API's 204 no-content
response — extraction SHALL complete successfully and yield zero record
batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no records and the API answers with no content
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit records ordered by the configured date field
ascending with `id` as the tie-breaker so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected tokens and permission errors),
criteria or cap errors reported by the API, and malformed JSON payloads
SHALL raise an error that includes the reported error code or failure
context; no partial batches SHALL be emitted from a failed request.

#### Scenario: Rejected credentials

- **WHEN** the API rejects the access token
- **THEN** extraction raises an error including the reported error code

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
