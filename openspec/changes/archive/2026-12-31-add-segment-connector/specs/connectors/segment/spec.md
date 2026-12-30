# connectors/segment Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Tracking Plans and their
validation rules from the Segment Public API (the Tracking Plan retrieval
model — raw events are not publicly pullable) so balt pipelines can load
plan inventory and rule definitions into Iceberg, Delta, or flat files under
the same projection, window, idempotency, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `updatedAt` — for `tracking_plans` and for
every bound rules stream — falls in the half-open interval `[start, end)`.
The list endpoints document no time filter, so the check is client-side
after paging, and the connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's `updatedAt` equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Record with a missing or unparsable time value is excluded

- **WHEN** a returned record has no parseable `updatedAt`
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Streams are a fixed workspace stream plus caller-bound rules streams

`streams()` SHALL return the fixed `tracking_plans` stream plus one rules
stream per plan declared in the constructor's `plans` mapping (stream name →
tracking plan id), each rules stream using the declared rules schema and
carrying its `plan_id` column. The connector MUST NOT introspect the
workspace to discover plans or columns, and MUST NOT synthesize rules
streams for unbound plans. An extract with a stream name that was not
declared SHALL raise an error listing the declared stream names.

#### Scenario: Plans mapping declares the rules streams

- **WHEN** the connector is constructed with `plans={"feedback_rules": "tp_…"}`
- **THEN** `streams()` returns `tracking_plans` and `feedback_rules` and extracting `feedback_rules` reads that plan's rules

#### Scenario: No bindings yields only the workspace stream

- **WHEN** the connector is constructed with no `plans` mapping
- **THEN** `streams()` returns exactly `tracking_plans`

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Projection is driven by the declared schema

Only declared columns SHALL be emitted; response fields that are not
declared MUST NOT appear in the output (a rule's `jsonSchema` travels as a
canonical-JSON string column so nested shape changes are data, not drift);
a declared column absent from every record of a fetched page SHALL raise an
error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

### Requirement: Required-count cursor pagination covers the entire window

Every request SHALL carry `pagination.count` (within the documented 1–1000
range) on the first and all subsequent pages; subsequent pages SHALL pass
`pagination.next` back verbatim as `pagination.cursor`, which MUST NOT be
parsed, constructed, or modified. Paging SHALL stop when `next` is absent or
a page returns an empty array, and records beyond the first page SHALL be
emitted.

#### Scenario: Count is present on every request

- **WHEN** extraction pages through plans or rules
- **THEN** each request carries the same `pagination.count`, including the first

#### Scenario: Cursor is opaque and followed verbatim

- **WHEN** a page returns `pagination.next`
- **THEN** the next request passes that value back as `pagination.cursor` unchanged

#### Scenario: Pagination stops when no next cursor is reported

- **WHEN** a page's response omits `pagination.next`
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The access token SHALL come from a constructor argument or the
`BALT_SEGMENT_ACCESS_TOKEN` environment variable, with the constructor value
taking precedence. Configuration errors SHALL name the environment variable.
Every request SHALL authenticate with `Authorization: Bearer <token>` and
`Accept: application/json` against the Segment Public API base URL.

#### Scenario: Token provided via environment

- **WHEN** the connector is constructed without arguments and `BALT_SEGMENT_ACCESS_TOKEN` is set
- **THEN** extraction authenticates with that token

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_SEGMENT_ACCESS_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no token is available from arguments or environment
- **THEN** the raised error names `BALT_SEGMENT_ACCESS_TOKEN`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching plans or rules
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged workspace SHALL
produce identical batches in the same order: `tracking_plans` sort by `id`,
rules sort by `(type, key, created_at)`, and JSON columns SHALL be
serialized canonically.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged workspace
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors without in-process retry

Non-success responses SHALL raise an error including the HTTP status and the
`errors[].message` text the API returned: a 401/403 additionally explaining
the likely causes (missing or revoked token, missing Tracking Plan read
scope, workspace without Protocols), a 429 with no automatic retry.
Connection failures SHALL raise a chained `ConnectionError` preserving the
original, and malformed or wrong-shape JSON SHALL raise naming the
endpoint; no partial batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API answers with HTTP 401
- **THEN** extraction raises an error including the status and the token/scope/Protocols causes, with zero batches emitted

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers with HTTP 429
- **THEN** the raised error includes the response message and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `api.segmentapis.com`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a data endpoint returns a body that is not the documented `{data, pagination}` shape
- **THEN** extraction raises naming the endpoint and emits zero batches
