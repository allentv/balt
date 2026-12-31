# connectors/confluence Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Confluence Cloud pages,
blog posts, and spaces over the CQL search and spaces REST APIs so balt
pipelines can load wiki history into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, express them as a server-side CQL `lastmodified` range that is a
deliberate superset of the window, and re-check each row's time value
against the half-open interval `[start, end)` while building batches, so
exactness never depends on CQL literal precision or the site's configured
timezone.

#### Scenario: Half-open window filtering

- **WHEN** extracting `pages` with window `[10:00, 12:00)` against pages last modified at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the pages last modified at 10:00 and 11:59 are emitted

#### Scenario: Spaces window on creation time

- **WHEN** extracting `spaces` with window `[10:00, 12:00)` against spaces created at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the spaces created at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows whose time value falls inside that historical window

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by
`StreamSpec.schema`. Response fields that are not declared MUST NOT appear
in the output, and a declared field absent from a successful API response
SHALL raise an error identifying the stream and the field before any batch
is emitted.

#### Scenario: Source gains a field

- **WHEN** Confluence returns additional fields beyond those declared after the stream schema is declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every row of a successful response page
- **THEN** extraction raises an error naming that stream and field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field is present in the response structure but null for some individual rows
- **THEN** extraction succeeds and those rows emit NULL for that field

### Requirement: Configuration comes from arguments or environment

Base URL, account email, and API token SHALL come from constructor
arguments or the `BALT_CONFLUENCE_BASE_URL`, `BALT_CONFLUENCE_EMAIL`, and
`BALT_CONFLUENCE_API_TOKEN` environment variables; the connector MUST NOT
hardcode credentials. Missing configuration SHALL raise an error naming the
missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and the three environment variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** an API token is passed to the constructor while `BALT_CONFLUENCE_API_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing `BALT_CONFLUENCE_*` variable

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching rows for a stream
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL order rows by the stream's time value ascending with
the content or space id as tie-breaker, applied as a total order before
batches are emitted, so repeated extraction of the same window against an
unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: Pagination covers the entire window

The connector SHALL follow the response's `_links.next` cursor URL until
no further link is reported — for the CQL search streams and for the
spaces stream alike — so rows beyond the first page are still emitted.

#### Scenario: Content window spanning multiple pages

- **WHEN** a CQL window matches more rows than one page returns
- **THEN** extraction follows every page and emits all matching rows in the declared order

#### Scenario: Space list spanning multiple pages

- **WHEN** the site has more spaces than one page returns
- **THEN** extraction follows every page and emits all in-window spaces in the declared order

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, transport
failures, and malformed JSON payloads SHALL raise an error that includes
the HTTP status or parse-failure context and the endpoint, with transport
failures chained as `ConnectionError`; no partial batches SHALL be emitted
from a failed request.

#### Scenario: Rejected credentials

- **WHEN** Confluence responds with 401 to a search request
- **THEN** extraction raises an error including status 401, the endpoint, and the `BALT_CONFLUENCE_*` credential variables

#### Scenario: Transport failure

- **WHEN** the HTTP request fails at the network level
- **THEN** extraction raises a `ConnectionError` chained to the original failure and emits zero batches

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object with a `results` list
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
