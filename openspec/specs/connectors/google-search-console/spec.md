# connectors/google-search-console Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Google Search Console
search-analytics rows (clicks, impressions, CTR, position by date, query,
page, country, and device) so balt pipelines can load search performance
data into Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, map them to the API's inclusive `startDate`/`endDate` calendar
dates in America/Los_Angeles (the timezone the API interprets dates in),
and enforce the half-open interval `[start, end)` on each row's date-bucket
start instant during batch construction, regardless of the API's inclusive
boundary semantics.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against rows whose date
  buckets start at 09:00, 10:00, and 12:00 on the same day
- **THEN** only the rows whose date bucket starts inside `[start, end)` are
  emitted

#### Scenario: Boundary rows are decided by the connector

- **WHEN** the API returns a row whose date-bucket start equals the window
  start or the window end
- **THEN** the row at the start is emitted and the row at the end is not

#### Scenario: Consecutive windows emit every date exactly once

- **WHEN** consecutive windows are extracted back to back against an
  unchanged source
- **THEN** every date row is emitted exactly once, by the window whose
  `[start, end)` interval contains that date bucket's start instant

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical
  window

### Requirement: Pagination covers the entire window

The connector SHALL page through results with `rowLimit` and `startRow`
offsets until a page returns fewer than `rowLimit` rows, so rows beyond the
first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more rows than one page returns
- **THEN** extraction advances `startRow` through every page and emits all
  matching rows

#### Scenario: Offset past the end of results

- **WHEN** `startRow` exceeds the number of available results
- **THEN** the API returns a successful empty page and extraction completes

### Requirement: Projection is driven by the declared schema

The connector SHALL request exactly the declared dimensions and emit exactly
the fields declared by `StreamSpec.schema`. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from
every row of a successful response SHALL raise an error identifying the
stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional fields beyond those declared (such as
  `responseAggregationType` or `metadata`)
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field (such as `position`) is absent from every row in
  a successful response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field is present in some rows but absent from
  others in a successful response
- **THEN** extraction succeeds and the rows missing the field emit NULL

#### Scenario: Row keys misaligned with declared dimensions

- **WHEN** a row's `keys` array has fewer entries than the declared
  dimensions
- **THEN** extraction raises an error identifying the stream and the
  mismatched dimension and emits zero batches

### Requirement: Configuration comes from arguments or environment

The site URL and access token SHALL come from constructor arguments or the
`BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL` and
`BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN` environment variables; the
connector MUST NOT hardcode credentials. Missing configuration SHALL raise
an error naming the missing setting. OAuth token acquisition and refresh
happen outside the connector.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and
  `BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a site URL or token is passed to the constructor while the
  matching `BALT_GOOGLE_SEARCH_CONSOLE_*` variable is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no site URL or token in arguments or
  environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name other than the configured
  stream
- **THEN** the connector raises an error listing the configured stream names

#### Scenario: Site URL is encoded in the request path

- **WHEN** the site is a domain property such as `sc-domain:example.com` or
  a URL-prefix property such as `https://www.example.com/`
- **THEN** the request path percent-encodes the site URL exactly as the API
  documents (`sites/{siteUrl}`)

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no rows
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The API sorts results by click count descending with arbitrary tie order,
so the connector SHALL emit rows ordered by `event_date` ascending with the
remaining declared dimension columns as tie-breakers, so repeated extraction
of the same window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Google API errors (including `quotaExceeded` from the short-term/long-term
load quotas, permission errors for missing `webmasters.readonly` scope, and
invalid-token errors), HTTP-level failures, and malformed JSON payloads
SHALL raise an error that includes the reported error reason/status or
failure context; no partial batches SHALL be emitted from a failed page.

#### Scenario: Quota exceeded

- **WHEN** the API responds with HTTP 403 and error reason `quotaExceeded`
- **THEN** extraction raises an error including the quota context and emits
  no batches

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 401/403 indicating an invalid or
  unauthorized token
- **THEN** extraction raises an error including the reported error status or
  reason

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  object
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
