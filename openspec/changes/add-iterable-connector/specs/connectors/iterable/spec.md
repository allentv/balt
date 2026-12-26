# connectors/iterable Delta Spec

## Purpose

Extract fixed-schema, window-bounded `campaigns` and `catalog_items`
streams from Iterable's campaign listing and Catalog APIs so balt pipelines
can load marketing metadata into Iceberg, Delta, or flat files under the
same projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: request parameters SHALL be derived from `window.start`/
`window.end`, every returned record SHALL be re-checked against the
half-open interval `[start, end)` on the stream's window timestamp
(`createdAt` for `campaigns`, `lastModified` for `catalog_items`), and the
connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records
  timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary is decided by the connector

- **WHEN** the API returns a record whose window timestamp equals the
  window start or the window end
- **THEN** the record at the start is emitted and the record at the end is
  not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical
  window

### Requirement: Pagination covers the entire window

The connector SHALL follow pagination (`nextPageUrl` for `campaigns`,
`page`/`pageSize` iteration for `catalog_items`) until the API reports no
further page, so records beyond the first page are still emitted. For
`campaigns`, when the server-side ascending `createdAt` sort places a whole
page at or after `window.end`, extraction SHALL stop paging instead of
fetching later pages.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every page and emits all matching records

#### Scenario: Paging stops once past the window

- **WHEN** a `campaigns` page consists entirely of records created at or
  after `window.end`
- **THEN** extraction stops requesting further pages

### Requirement: Catalog streams are caller-bound, campaigns are fixed

The `campaigns` stream SHALL be fixed and require no caller bindings. Each
`catalog_items` stream SHALL be a caller-declared binding of a stream name
to a catalog name; the connector MUST NOT introspect the API to discover
catalogs or columns. Extracting a stream name that was not declared SHALL
raise an error listing the declared stream names.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: One stream per bound catalog

- **WHEN** the connector is bound to two catalog names
- **THEN** `streams()` returns `campaigns` plus one `catalog_items` spec
  per bound catalog, without contacting the API

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by each
`StreamSpec.schema`, parsing Iterable's epoch-millisecond timestamps as
tz-aware UTC. Response fields that are not declared MUST NOT appear in the
output, and a declared field absent from every record of a successful
response SHALL raise an error identifying the stream and the field before
any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful
  response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `startAt`) is present in the
  response structure but null or absent on some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor `api_key` argument or the
`BALT_ITERABLE_API_KEY` environment variable, and SHALL be sent in the
`Api-Key` header. The base URL SHALL come from a constructor `base_url`
argument or `BALT_ITERABLE_BASE_URL`, defaulting to
`https://api.iterable.com`. The connector MUST NOT hardcode credentials;
missing configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without `api_key` and
  `BALT_ITERABLE_API_KEY` is set
- **THEN** extraction authenticates using that value in the `Api-Key`
  header

#### Scenario: Constructor overrides environment

- **WHEN** `api_key` or `base_url` is passed to the constructor while the
  corresponding environment variable is also set
- **THEN** the constructor value is used

#### Scenario: EU project uses the EU base URL

- **WHEN** `BALT_ITERABLE_BASE_URL` is `https://api.eu.iterable.com`
- **THEN** extraction issues every request against that host

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no key in arguments or environment
- **THEN** extraction raises an error naming `BALT_ITERABLE_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no campaigns or catalog items
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged project SHALL
produce identical batches in the same order: `campaigns` records SHALL be
emitted ordered by ascending `createdAt` then ascending `id`, and
`catalog_items` records by ascending `item_id`, regardless of page arrival
order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged project
- **THEN** both runs emit the same batches in the same order

#### Scenario: Page arrival order does not leak into the stream

- **WHEN** API pages arrive in an order inconsistent with the declared
  ordering
- **THEN** emitted records still follow the declared ordering

### Requirement: API failures raise actionable errors

Non-2xx responses (including `403` key/permission failures and `404`
missing catalogs), malformed JSON payloads, and responses missing the
expected record list SHALL raise an error that includes the HTTP status,
endpoint, or parse context needed for diagnosis; no partial batches SHALL
be emitted from a failed extract.

#### Scenario: Rejected key

- **WHEN** the API responds `403` for an invalid or under-scoped key
- **THEN** extraction raises an error including the status and the API's
  error message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  object
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
