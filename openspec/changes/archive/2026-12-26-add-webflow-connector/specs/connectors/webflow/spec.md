# connectors/webflow Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Webflow sites, CMS
collections, and CMS items from the Webflow Data API v2 so balt pipelines can
load site and content inventories into Iceberg, Delta, or flat files under
the same projection, window, idempotency, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and MUST NOT read wall-clock time when deriving window bounds. All
three streams are timestamped resources: a row SHALL be emitted only when
its `last_updated` value lies in the half-open interval `[start, end)`.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows last updated 2025-12-31T23:00Z, 2026-01-01T00:00Z, 2026-01-02T23:59Z, and 2026-01-03T00:00Z
- **THEN** only the rows updated at 2026-01-01T00:00Z and 2026-01-02T23:59Z are emitted

#### Scenario: Sub-day window selects by row timestamp

- **WHEN** extracting with a window that starts and ends within the same day
- **THEN** only rows whose `last_updated` falls inside the window are emitted, and no partial rows are synthesized

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Each declared stream reads its own endpoint

The `sites` stream SHALL be served by `GET /v2/sites`, the `collections`
stream by `GET /v2/sites/{site_id}/collections` for the configured site, and
the `items` stream by `GET /v2/collections/{collection_id}/items` for every
collection of the configured site, with each emitted item row carrying the
id of the collection it came from. An extract with a stream name that was not
declared SHALL raise an error listing the declared stream names.

#### Scenario: Stream selects its endpoint

- **WHEN** the `collections` stream is extracted
- **THEN** the request targets the configured site's collections endpoint and not the sites endpoint

#### Scenario: Items span every collection of the site

- **WHEN** the configured site has three collections
- **THEN** extraction reads items from all three collections and tags each row with its `collection_id`

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination covers the entire item list

The connector SHALL request items with `offset`/`limit` paging, advancing
`offset` by the response's `pagination` values until every item has been
fetched, so items beyond the first page are still emitted. A failure on any
later page SHALL abort the extraction with zero batches rather than emit the
pages collected so far.

#### Scenario: Collection spanning multiple pages

- **WHEN** a collection holds more items than one page returns
- **THEN** extraction follows every page and emits every in-window item exactly once

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: API version is pinned through the v2 namespace

Requests SHALL target the Data API v2 production namespace (`/v2/` paths)
and send `Accept: application/json`; the connector MUST NOT send the retired
v1 version request headers (`accept-version`, `api_version`) or the `/beta/`
namespace.

#### Scenario: Requests are v2-namespaced

- **WHEN** any stream is extracted
- **THEN** every request path begins with `/v2/` and carries `Accept: application/json`

#### Scenario: Beta endpoints are never used

- **WHEN** extraction runs against Webflow
- **THEN** no request targets the `/beta/` namespace

### Requirement: Projection is driven by the declared schema

The connector SHALL parse only the fields declared by `StreamSpec.schema`
for the configured stream: undeclared response fields MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise
an error identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns site, collection, or item fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

### Requirement: CMS items fit one declared schema

CMS item content fields beyond the promoted `name` and `slug` SHALL be
carried as a single compact-JSON `field_data` column, so one declared schema
fits every collection; a missing or non-object `fieldData` object SHALL
raise before any batch is emitted.

#### Scenario: Collection-specific content fields fit one schema

- **WHEN** two collections carry completely different content fields
- **THEN** both collections' items are emitted with the same declared schema, with their content fields inside `field_data`

### Requirement: Configuration comes from arguments or environment

The access token and site id SHALL come from constructor arguments or the
`BALT_WEBFLOW_ACCESS_TOKEN` and `BALT_WEBFLOW_SITE_ID` environment
variables; the connector MUST NOT hardcode credentials. Missing
configuration SHALL raise an error naming the missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Bearer` against the configured site

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_WEBFLOW_ACCESS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no access token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows for the requested stream, extraction SHALL
complete successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no rows last updated in the interval
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order — sites and
collections by ascending id, items by ascending (`collection_id`, `id`) — so
repeated extraction of the same window against an unchanged source produces
identical batches in the same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

HTTP-level failures (including rate limiting) and malformed JSON payloads
SHALL raise an error that includes the status, endpoint, and reported
message; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 401 and an error message
- **THEN** extraction raises an error including the status and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON structure
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
