# connectors/jira Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Jira issues from the Jira
Cloud REST API so balt pipelines can load issue history into Iceberg, Delta, or
flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and express them in the JQL predicate as `updated >= start AND
updated < end`, and re-check each issue's `updated` value against the
half-open interval `[start, end)` while building batches, so sub-second
window bounds are exact regardless of JQL literal precision.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against issues updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the issues updated at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the issues updated inside that historical window

### Requirement: Projection is driven by the declared schema

The connector SHALL request and emit exactly the fields declared by
`StreamSpec.schema`. Response fields that are not declared MUST NOT appear in
the output, and a declared field absent from a successful API response SHALL
raise an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** Jira returns additional fields beyond those declared after the stream schema is declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every issue in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field is present in the response structure but absent from some individual issues
- **THEN** extraction succeeds and those issues emit NULL for that field

### Requirement: Configuration comes from arguments or environment

Base URL, account email, and API token SHALL come from constructor arguments
or the `BALT_JIRA_BASE_URL`, `BALT_JIRA_EMAIL`, and `BALT_JIRA_API_TOKEN`
environment variables; the connector MUST NOT hardcode credentials. Missing
configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the three environment variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** an API token is passed to the constructor while `BALT_JIRA_API_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no issues, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching issues
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit issues ordered by their `updated` timestamp with a
stable tie-breaker on issue key, so repeated extraction of the same window
against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: Pagination covers the entire window

The connector SHALL follow `nextPageToken` pagination until Jira reports no
further pages, so issues beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more issues than one page returns
- **THEN** extraction follows every page and emits all matching issues in the declared order

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, and malformed
JSON payloads SHALL raise an error that includes the HTTP status or parse
failure context; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** Jira responds with 401 to the search request
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
