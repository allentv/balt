# connectors/buildkite Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Buildkite builds from the
Buildkite REST API so balt pipelines can load CI/CD history into Iceberg,
Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and pass them to the API as `created_from`/`created_to` covering the
window, and enforce the half-open interval `[start, end)` on each build's
`created_at` while building batches, independently of the API's boundary
inclusiveness.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against builds created at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the builds created at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the builds created inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow every page of results and emit all builds in the
window. The API rejects pages deeper than `page × per_page > 1000`; when that
limit is reached, the connector SHALL split the remaining time range and
query the halves so no build in the window is skipped, duplicated, or
reordered.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more builds than one page returns
- **THEN** extraction follows every page and emits all matching builds in the declared order

#### Scenario: Window exceeding the deep-page limit

- **WHEN** a window contains more builds than the API's deep-page budget allows fetching linearly
- **THEN** the connector queries time sub-windows that jointly cover the window and still emits every build exactly once in `created_at` order

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`,
flattening nested objects (pipeline, creator) into the declared columns.
Response fields that are not declared MUST NOT appear in the output, and a
declared field absent from a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional build fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every build in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `finished_at`) is present in the response structure but null for some builds
- **THEN** extraction succeeds and those builds emit NULL for that field

### Requirement: Configuration comes from arguments or environment

API token and organization slug SHALL come from constructor arguments or the
`BALT_BUILDKITE_API_TOKEN` and `BALT_BUILDKITE_ORG_SLUG` environment
variables; the connector MUST NOT hardcode credentials. Missing configuration
SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_BUILDKITE_API_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no builds, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with zero
record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no builds
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit builds ordered by `created_at` ascending with a
stable tie-breaker on build id, so repeated extraction of the same window
against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, and malformed
JSON payloads SHALL raise an error that includes the HTTP status or parse
failure context; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** Buildkite responds with 401 to the builds request
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
