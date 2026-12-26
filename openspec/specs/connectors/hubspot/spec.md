# connectors/hubspot Specification

## Purpose

Extracts fixed-schema, window-bounded streams of HubSpot CRM contact records
from the CRM Search API so balt pipelines can load HubSpot data into Iceberg,
Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, send them to the search endpoint as a `lastmodifieddate` filter
group (`GTE` start, `LT` end in epoch milliseconds), and enforce the
half-open interval `[start, end)` on each record's parsed timestamp during
batch construction.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against contacts last modified at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the contacts at 10:00 and 11:59 are emitted

#### Scenario: Boundary records are decided by the connector

- **WHEN** a record's timestamp equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `paging.next.after` cursors until the response
omits one, so records beyond the first 200-row page are still emitted. Pages
SHALL be requested with the cursor returned by the immediately preceding
page of the same query.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every cursor and emits all matching records

#### Scenario: Last page ends pagination

- **WHEN** a successful page response contains no `paging.next.after`
- **THEN** extraction stops requesting pages and processes what it has

### Requirement: Windows larger than the search result cap are still fully extracted

A single search query is capped at 10,000 total results. When a window's
query reports (or would reach) that cap, the connector SHALL split the
window at its midpoint on the filter timestamp and extract each sub-window
independently, repeating as needed, so that no in-window record is dropped
or truncated.

#### Scenario: Window over the 10,000-result cap

- **WHEN** a window matches more than 10,000 contacts in one query
- **THEN** extraction splits the window and emits every matching record

#### Scenario: Split windows produce no duplicates

- **WHEN** a window has been split to stay under the cap
- **THEN** each record appears exactly once in the emitted stream

### Requirement: Projection is driven by the declared schema

The connector SHALL request and emit exactly the fields declared by
`StreamSpec.schema`. Response fields that are not declared MUST NOT appear
in the output, and a declared field absent from a successful response SHALL
raise an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** HubSpot returns additional record properties beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable property (such as `lifecyclestage`) is absent from some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The private app token SHALL come from a constructor argument or the
`BALT_HUBSPOT_PRIVATE_APP_TOKEN` environment variable; the connector MUST
NOT hardcode credentials. Missing configuration SHALL raise an error naming
the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_HUBSPOT_PRIVATE_APP_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_HUBSPOT_PRIVATE_APP_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name other than the configured contact stream
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching contacts
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Although the API pages with offset cursors over a non-unique sort key, the
connector SHALL deduplicate records by id and emit them ordered by
`lastmodifieddate` ascending with id as the tie-breaker, so repeated
extraction of the same window against an unchanged source produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Record repeated across a page boundary is emitted once

- **WHEN** offset paging returns the same record on two adjacent pages
- **THEN** the record appears exactly once in the emitted stream

### Requirement: API failures raise actionable errors

HTTP-level failures (including rejected credentials, validation errors, and
rate limiting) and malformed JSON payloads SHALL raise an error that
includes the reported status, message, or failure context; no partial
batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 for the private app token
- **THEN** extraction raises an error including the status and message

#### Scenario: Validation failure

- **WHEN** the search request is rejected with a 400 validation message
- **THEN** extraction raises an error including that message and emits zero batches from the failed page

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
