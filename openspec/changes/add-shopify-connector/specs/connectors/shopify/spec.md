# connectors/shopify Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from the Shopify
Admin GraphQL API so balt pipelines can load order, product, and customer
data into Iceberg, Delta, or flat files under the same projection,
window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and select records whose `updated_at` value
falls in the half-open interval `[start, end)`. A server-side search
range MAY narrow each request but SHALL be treated only as a pre-filter:
every returned record SHALL be re-checked against the exact bounds
client-side. The connector MUST NOT read wall-clock time when deriving
window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: The client-side check decides membership

- **WHEN** a record's `updated_at` equals the window start or the window end, or the server ignores the search range entirely
- **THEN** the record at the start is emitted, the record at the end is not, and records outside the window are still excluded

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Fixed streams are declared, never introspected

The connector SHALL return exactly the `orders`, `products`, and
`customers` streams with their declared schemas and MUST NOT introspect
the store to discover streams or columns. Only declared columns SHALL be
emitted; undeclared source fields MUST NOT appear in the output. A
declared column absent from every record of a fetched page SHALL raise
an error identifying the stream and column before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record of a fetched page for a stream
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `orders`, `products`, or `customers`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination is deterministic and recovers from the deep-pagination cap

Each stream SHALL be fetched with forward cursor pagination ordered
ascending by `updated_at` — the sort key matching the search field — at
the connection's maximum page size. A node delivered more than once by a
mid-scan cursor shift SHALL be emitted exactly once, rows SHALL be
sorted by `(updated_at, id)` before fixed-size batches are emitted, and
the whole window SHALL be fetched before the first batch, so
re-extraction of an unchanged store produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged store
- **THEN** both runs emit the same batches in the same order

#### Scenario: A re-delivered node is deduplicated

- **WHEN** an edit during extraction causes the connection to deliver the same node again after the cursor passed it
- **THEN** the record is emitted exactly once for the window

#### Scenario: Pagination cap splits the window instead of truncating

- **WHEN** fetched nodes reach the API's 25,000-object pagination limit while more pages remain
- **THEN** the window is split at its midpoint and every matching record is still emitted exactly once

#### Scenario: Split depth exhausted raises

- **WHEN** the window keeps hitting the pagination cap down to the maximum split depth
- **THEN** extraction raises an actionable error naming the window and emits zero batches

### Requirement: Configuration comes from arguments or environment

The store domain and Admin API access token SHALL come from constructor
arguments or the `BALT_SHOPIFY_SHOP` and `BALT_SHOPIFY_ACCESS_TOKEN`
environment variables, with constructor values taking precedence.
Configuration errors SHALL name the environment variable that would
resolve the problem.

#### Scenario: Configuration provided via environment

- **WHEN** the connector is constructed without arguments and both `BALT_SHOPIFY_*` variables are set
- **THEN** extraction targets that store with that token

#### Scenario: Constructor overrides environment

- **WHEN** a store domain is passed to the constructor while `BALT_SHOPIFY_SHOP` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no store domain is available from arguments or environment
- **THEN** the raised error names `BALT_SHOPIFY_SHOP`

### Requirement: Authentication uses the Admin API access token header

Every request SHALL carry the configured Admin API access token in the
`X-Shopify-Access-Token` header. A rejected request (HTTP 401 or 403)
SHALL raise an error identifying the endpoint and status so the operator
can check the token value and the store's granted API scopes.

#### Scenario: Token header sent on every request

- **WHEN** any page of any stream is requested
- **THEN** the request carries `X-Shopify-Access-Token` with the configured token

#### Scenario: Rejected token raises an actionable error

- **WHEN** the store answers a data request with HTTP 401 or 403
- **THEN** extraction raises an error naming the endpoint and status and emits zero batches

### Requirement: Extraction is read-only

The connector SHALL issue only GraphQL read queries and MUST NOT issue
any mutation, webhook subscription, or other store modification.

#### Scenario: Requests contain only query documents

- **WHEN** any stream is extracted
- **THEN** every request body carries only the `query` and `variables` members and no mutation operation is ever sent

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete
successfully and the result SHALL be a stream whose schema equals
`StreamSpec.schema` with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Failures raise actionable errors without in-process retry

Errors reported in a GraphQL response body SHALL raise naming the stream
with the API's error messages and `extensions.code` values, including
throttle responses with their available rate-limit information.
Connection failures SHALL raise a chained `ConnectionError` preserving
the original failure, and malformed responses SHALL raise before any
batch is emitted. The connector MUST NOT retry in-process; the
orchestrator re-runs the same window, which stays idempotent.

#### Scenario: Throttled response is actionable

- **WHEN** the API answers with HTTP 200 carrying a `THROTTLED` GraphQL error
- **THEN** the raised error includes the throttle code and rate-limit details, and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to the store domain
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure

#### Scenario: Malformed response body

- **WHEN** a response body is not valid JSON or lacks the expected data shape
- **THEN** extraction raises naming the stream and emits zero batches
