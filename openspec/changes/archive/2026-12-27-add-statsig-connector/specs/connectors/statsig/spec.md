# connectors/statsig Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of feature gates, dynamic
configs, and console audit-log entries from the Statsig Console API so balt
pipelines can load flag-as-code inventory and change history into Iceberg,
Delta, or flat files under the same projection, window, idempotency, and
failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field falls in the half-open
interval `[start, end)`: the effective change time (`lastModifiedTime` when
set, else `createdTime`) for `gates`/`configs`, the `date`+`time`
reconstruction for `audit_logs`. The client-side half-open check SHALL be
authoritative, and the connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** an audit entry's timestamp equals the window start or the window end
- **THEN** the entry at the start is emitted and the entry at the end is not

#### Scenario: Never-modified object falls back to creation time

- **WHEN** a gate or config has no `lastModifiedTime` and its `createdTime` falls in the window
- **THEN** the record is emitted

#### Scenario: Object modified outside the window is excluded

- **WHEN** a gate's effective change time falls outside the window
- **THEN** the record does not appear in the extract

#### Scenario: Record with a missing or unparsable time value is excluded

- **WHEN** a returned record has no parseable value for the stream's time field
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Audit requests carry window-derived date bounds

The audit request SHALL send day-granular `startDate`/`endDate` (YYYY-MM-DD)
computed only from the window and MUST NOT omit them in favor of the API's
wall-clock-relative defaults; the client-side check on the reconstructed
timestamp SHALL decide membership over the inclusive server bounds.

#### Scenario: Date bounds are derived only from the window

- **WHEN** an audit request is built for a window
- **THEN** it carries `startDate` and `endDate` as the UTC dates of `window.start` and `window.end`, never omitted

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `gates`, `configs`, and
`audit_logs` streams with their declared schemas; the connector MUST NOT
introspect the project to discover streams or columns. Only declared columns
SHALL be emitted; source fields that are not declared MUST NOT appear in the
output; a declared column absent from every record of a fetched page SHALL
raise an error identifying the stream and column before any batch is
emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records carry fields not present in the declared schema (`permalink`, `targetApps`, `holdoutIDs`, …)
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `gates`, `configs`, or `audit_logs`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Page-number pagination covers the entire window

Every request SHALL carry explicit `limit` and `page` parameters, pages SHALL
be fetched sequentially starting at page 1, and paging SHALL stop when the
response's `pagination.nextPage` is null/absent or a page returns an empty
`data` array. Records beyond the first page SHALL be emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every `nextPage` and emits all matching records

#### Scenario: Pagination stops when no next page is reported

- **WHEN** a full page is followed by a pagination object with no `nextPage`
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The Console API key SHALL come from a constructor argument or the
`BALT_STATSIG_API_KEY` environment variable, with the constructor value
taking precedence. Configuration errors SHALL name the environment variable.
Every request SHALL carry `STATSIG-API-KEY` with that key and
`STATSIG-API-VERSION: 20240601`.

#### Scenario: Key provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_STATSIG_API_KEY` is set
- **THEN** extraction authenticates with that key

#### Scenario: Constructor overrides environment

- **WHEN** a key is passed to the constructor while `BALT_STATSIG_API_KEY` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no key is available from arguments or environment
- **THEN** the raised error names `BALT_STATSIG_API_KEY`

#### Scenario: Required headers are present

- **WHEN** extraction issues any request
- **THEN** the request carries both `STATSIG-API-KEY` and `STATSIG-API-VERSION: 20240601`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged project SHALL
produce identical batches in the same order: rows sort by `id` for
`gates`/`configs` and by `(event_time, id)` for `audit_logs`, and JSON
columns SHALL be serialized canonically.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged project
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors without in-process retry

Non-2xx responses SHALL raise an error including the HTTP status and the
API's response message; HTTP 401 SHALL additionally explain that the key
must be a Console API key (client/server keys cannot call this API) and HTTP
403 the missing role scope; HTTP 429 SHALL raise with no automatic retry;
connection failures SHALL raise a chained `ConnectionError` preserving the
original; malformed or wrong-shape JSON SHALL raise naming the endpoint. No
partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API answers with HTTP 401
- **THEN** extraction raises an error including the status and the Console-API-key cause, with zero batches emitted

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers with HTTP 429
- **THEN** the raised error includes the response message and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `statsigapi.net`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not the documented `{message, data, pagination}` shape
- **THEN** extraction raises naming the endpoint and emits zero batches
