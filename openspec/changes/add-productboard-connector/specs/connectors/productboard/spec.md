# connectors/productboard Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of product entities (features,
subfeatures, products, components) and feedback notes from the Productboard
REST API v2 so balt pipelines can load product structure and customer
feedback into Iceberg, Delta, or flat files under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: `features` and `items` select entities by `updatedAt`, `notes` by
`createdAt`, each in the half-open interval `[start, end)`. The client-side
half-open check SHALL be authoritative over any server bound, and the
connector MUST NOT read wall-clock time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Record with a missing or unparsable time value is excluded

- **WHEN** a returned record has no parseable value for the stream's time field
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Notes requests carry inclusive window-derived bounds

The notes request SHALL send `createdFrom = start` and `createdTo = end` —
the endpoint's documented inclusive ISO-8601 bounds — computed only from
the window; the exact client-side half-open check SHALL then decide
membership, since the inclusive `createdTo` may return a note stamped
exactly at `window.end`.

#### Scenario: Inclusive server bound does not widen the window

- **WHEN** the notes endpoint returns a note stamped exactly at `window.end` because `createdTo` is inclusive
- **THEN** the client-side check drops it and no note at `window.start` is lost

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `features`, `items`, and `notes`
streams with their declared schemas: `features` requests entity types
`feature` and `subfeature`, `items` requests `product` and `component`. The
connector MUST NOT introspect the workspace to discover streams, entity
types, or columns.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `features`, `items`, or `notes`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by the declared schema

Only declared columns SHALL be emitted: the system columns `id`, `type`,
`created_at`, `updated_at` plus one `fields` column carrying the record's
configured fields as canonical JSON. Source fields that are not declared
MUST NOT appear as columns, and a declared column absent from every record
of a fetched page SHALL raise identifying the stream and column before any
batch is emitted.

#### Scenario: Workspace-configured fields never widen the schema

- **WHEN** entities or notes carry configured fields beyond the declared columns
- **THEN** those fields appear only inside the canonical-JSON `fields` column and the Arrow schema is unchanged

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared system column is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Redacted PII values pass through unchanged

- **WHEN** the API returns `[redacted]` in place of email fields because the token lacks the PII scope
- **THEN** extraction succeeds and the redacted string is carried as an ordinary value

### Requirement: Cursor pagination covers the entire window

The connector SHALL follow each response's `links.next` link — carrying the
opaque `pageCursor` — until it is absent, and MUST NOT construct, parse, or
modify cursors. Records beyond the first page SHALL be emitted, and only
documented query parameters SHALL be sent.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every `links.next` and emits all matching records

#### Scenario: Pagination stops when no next link is present

- **WHEN** a page's response has no `links.next`
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The API token SHALL come from a constructor argument or the
`BALT_PRODUCTBOARD_API_TOKEN` environment variable, with the constructor
value taking precedence. Configuration errors SHALL name the environment
variable. Every request SHALL authenticate with `Authorization: Bearer`
against the versioned v2 base URL.

#### Scenario: Token provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_PRODUCTBOARD_API_TOKEN` is set
- **THEN** extraction authenticates with that token

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_PRODUCTBOARD_API_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no token is available from arguments or environment
- **THEN** the raised error names `BALT_PRODUCTBOARD_API_TOKEN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged workspace SHALL
produce identical batches in the same order: `notes` are buffered from
newest-first pages and emitted ascending by `(created_at, id)`;
`features`/`items` sort by `id`; JSON columns SHALL be serialized
canonically.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged workspace
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors without in-process retry

Non-2xx responses SHALL raise an error including the HTTP status and the
API's error context: 401/403 explaining the likely token/scope causes, a
documented 400 (invalid entity type or date range) surfacing the API
message, 429 with no automatic retry. Connection failures SHALL raise a
chained `ConnectionError` preserving the original, and malformed or
wrong-shape JSON SHALL raise naming the endpoint; no partial batches SHALL
be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API answers with HTTP 401
- **THEN** extraction raises an error including the status and the token/scope cause, with zero batches emitted

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers with HTTP 429
- **THEN** the raised error includes the status and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `api.productboard.com`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not the documented `{data, links}` shape
- **THEN** extraction raises naming the endpoint and emits zero batches
