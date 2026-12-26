# connectors/navan Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from the Navan Expense API
so balt pipelines can load expense transactions and accounting audit
events into Iceberg, Delta, or flat files under the same projection,
window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `transaction_date` for
`transactions`, `event_timestamp` for `audit_logs` — falls in the half-open
interval `[start, end)`. A server-side range query MAY narrow the request but
SHALL be treated only as a pre-filter: every record returned SHALL be re-checked
against the exact bounds client-side. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

#### Scenario: Null window time excludes the record

- **WHEN** a returned record has a null `transaction_date` or `event_timestamp`
- **THEN** the record is skipped and the remaining in-window records are still emitted

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `transactions` and `audit_logs`
streams with their declared schemas; the connector MUST NOT introspect the
tenant to discover streams or columns. Only declared columns SHALL be emitted,
undeclared source fields MUST NOT appear in the output, and a declared column
absent from every record of a fetched page SHALL raise an error identifying
the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record returned for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `transactions` or `audit_logs`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Range caps split windows without losing records

Windows wider than the API's documented range caps — 93 days for transaction
date filters, 31 days for audit-log ranges — SHALL be split into deterministic
sub-windows derived only from the window bounds, each fetched independently,
so every matching record is still emitted exactly once. The split MUST NOT
truncate or drop any sub-window of the requested range.

#### Scenario: Window wider than the range cap is split, not truncated

- **WHEN** the requested window exceeds the endpoint's maximum date range
- **THEN** the window is split into sub-windows and every matching record is still emitted exactly once

#### Scenario: Server-side pre-filter stays padded past the exact bounds

- **WHEN** a transaction date-range request is built for a window
- **THEN** the request spans at least the window's dates so boundary-day records are never lost to undocumented range inclusiveness

### Requirement: Pagination and emission are deterministic

Each stream SHALL be fetched with cursor pagination followed to exhaustion,
and the connector SHALL sort all windowed rows by `(time field, id)` before
emitting fixed-size batches, so repeated extraction of an unchanged source
produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged tenant
- **THEN** both runs emit the same batches in the same order

#### Scenario: Pagination stops when the cursor is exhausted

- **WHEN** a fetched page reports no next cursor
- **THEN** extraction ends without requesting further pages

### Requirement: Configuration comes from arguments or environment

The client id, client secret, and region SHALL come from constructor arguments
or the `BALT_NAVAN_CLIENT_ID`, `BALT_NAVAN_CLIENT_SECRET`, and
`BALT_NAVAN_REGION` environment variables, with constructor values taking
precedence. Configuration errors SHALL name the environment variable that
would resolve the problem.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and the `BALT_NAVAN_*` variables are set
- **THEN** extraction authenticates against the Navan tenant

#### Scenario: Constructor overrides environment

- **WHEN** a client secret is passed to the constructor while `BALT_NAVAN_CLIENT_SECRET` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no client id is available from arguments or environment
- **THEN** the raised error names `BALT_NAVAN_CLIENT_ID`

### Requirement: Authentication uses the client-credentials grant

The connector SHALL obtain an access token by requesting the
client-credentials grant against the tenant region's token endpoint with the
configured client id and client secret and no `scope` parameter, and SHALL
send it as `Authorization: Bearer` on every data request. EU-region
configuration SHALL also send Navan's required `X-ta-region=EU` header. A
token response lacking an access token SHALL raise before any data request.

#### Scenario: Token request shape

- **WHEN** extraction starts with configured credentials
- **THEN** a client-credentials token request carrying the client id and secret is made before any data request

#### Scenario: Token response without access token raises

- **WHEN** the token endpoint returns a successful response with no access token
- **THEN** extraction raises naming the token endpoint and emits zero batches

#### Scenario: EU region sends the region header

- **WHEN** the region is configured as `EU`
- **THEN** data requests carry `X-ta-region=EU` and tokens are requested from the EU token endpoint

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors

HTTP error responses SHALL raise an error identifying the endpoint and
status and including the API's `message` field when present; every raised
error SHALL preserve the `ta-request-uuid` response header when present.
Connection failures SHALL raise a chained `ConnectionError` preserving the
original failure, and malformed (non-object or missing-`content`) list
responses SHALL raise before any batch is emitted.

#### Scenario: Out-of-range window surfaces the API explanation

- **WHEN** the API rejects a window with HTTP 400 explaining its date-range, lookback, or future-`to` constraint
- **THEN** the raised error includes that `message` and no record is silently dropped

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the API host
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed list response

- **WHEN** a data endpoint returns a body that is not a JSON object with a `content` array
- **THEN** extraction raises naming the endpoint and emits zero batches

### Requirement: The connector never retries in-process

The connector MUST NOT retry or sleep in-process; on rate limiting
(HTTP 429) it SHALL raise an error surfacing the response headers, leaving
backoff to the orchestrator, which re-runs the same window idempotently.

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers a data request with HTTP 429
- **THEN** the raised error includes the response headers and no retry is attempted
