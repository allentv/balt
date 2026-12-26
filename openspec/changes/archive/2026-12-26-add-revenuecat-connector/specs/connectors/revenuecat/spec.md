# connectors/revenuecat Delta Spec

## Purpose

Extract fixed-schema, window-bounded subscriber and purchase-transaction
streams from the RevenueCat REST API so balt pipelines can load RevenueCat
customer and revenue data under the same projection, window, idempotency,
and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the
`ExtractWindow` argument and apply them client-side, since no RevenueCat
list endpoint offers a date filter: the `subscribers` stream SHALL emit
only customers whose `first_seen_at` falls in the half-open interval
`[start, end)`, and the `transactions` stream SHALL emit only purchases
whose `purchased_at` falls in that interval. Wall-clock time MUST NOT be
used when deriving window bounds.

#### Scenario: Half-open subscriber windowing

- **WHEN** extracting `subscribers` with window `[start, end)` against
  customers whose `first_seen_at` equals `start - 1 ms`, `start`, and `end`
- **THEN** only the customer whose `first_seen_at` equals `start` is emitted

#### Scenario: Half-open transaction windowing

- **WHEN** extracting `transactions` with window `[start, end)` against a
  purchase made exactly at `end`
- **THEN** that purchase is not emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows whose timestamps lie inside
  that historical window

### Requirement: Each stream emits its own resource semantics

The `subscribers` stream SHALL emit customer records (id, first/last seen,
last-seen platform attributes) and the `transactions` stream SHALL emit
purchase records (id, customer, product, purchased_at, quantity, status,
store, environment, revenue breakdown) with exactly their declared fixed
schemas. A customer whose `first_seen_at` is outside the window MUST NOT
appear in `subscribers`, and a purchase outside the window MUST NOT appear
in `transactions`.

#### Scenario: Out-of-window customer is excluded

- **WHEN** a customer first seen before the window is walked and the window
  covers later customers only
- **THEN** `subscribers` emits only customers first seen inside the window

#### Scenario: Purchase carries its customer linkage

- **WHEN** a purchase inside the window is emitted
- **THEN** its record carries the purchase id, the owning customer id, the
  product id, and the declared revenue fields

### Requirement: Pagination is followed to exhaustion and any page failure aborts

The connector SHALL walk cursor pagination (`starting_after` /
`next_page`) to exhaustion, using each response's `next_page` cursor
exactly as returned (never re-encoded), and SHALL fetch the per-customer
purchase pages for the `transactions` stream the same way. A failure on any
page SHALL raise and the whole extract SHALL emit zero batches.

#### Scenario: Multi-page window emits every matching row once

- **WHEN** matching customers or purchases span several cursor pages
- **THEN** each matching row is emitted exactly once

#### Scenario: Failure on a later page emits nothing

- **WHEN** the first page parses but a later page request fails
- **THEN** zero batches are emitted and the error preserves the failing
  response

### Requirement: Records carry exactly the declared columns

Each emitted row SHALL carry exactly the columns declared by its stream's
`StreamSpec`, projected from the JSON response: epoch-millisecond
timestamps converted to tz-aware UTC Arrow timestamps, revenue amounts
converted to float64, and undeclared response fields (nested entitlement
and attribute lists, experiment enrollment, `object`/`project_id` markers)
dropped, never emitted.

#### Scenario: Nested and marker fields are dropped

- **WHEN** a response item carries nested `active_entitlements` and
  `attributes` lists alongside the declared fields
- **THEN** emitted batches carry only the declared columns

### Requirement: Schema drift cannot widen or silently null-fill output

Response fields that are not declared MUST NOT appear in the output. A
declared field missing from a response item SHALL raise an error naming the
stream and the field with zero batches emitted; the connector MUST NOT
null-fill a missing declared field. Declared nullable fields present as
JSON `null` SHALL emit NULL.

#### Scenario: Added API field leaves the stream unchanged

- **WHEN** RevenueCat adds a new field to customer or purchase objects
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared field missing raises with zero batches

- **WHEN** a response item lacks a declared field
- **THEN** extraction raises naming the stream and the field and zero
  batches are emitted

### Requirement: Emission order is deterministic

Rows SHALL be emitted ordered by the stream's window timestamp
(`first_seen_at` for `subscribers`, `purchased_at` for `transactions`)
ascending, then by id ascending (NULL ordering before any non-NULL value),
regardless of API page order, so an unchanged window always yields the same
sequence of records.

#### Scenario: Cursor page order is not trusted

- **WHEN** API pages return items in an order different from their
  timestamps
- **THEN** emitted records are ordered by ascending window timestamp, then
  by id

### Requirement: Configuration comes from arguments or environment

The secret API key and project id SHALL come from constructor arguments or
the `BALT_REVENUECAT_API_KEY` and `BALT_REVENUECAT_PROJECT_ID` environment
variables; constructor arguments SHALL override the environment, and a
missing value SHALL raise naming the offending `BALT_REVENUECAT_*` variable.

#### Scenario: Constructor overrides environment

- **WHEN** an API key is passed to the constructor while
  `BALT_REVENUECAT_API_KEY` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** the connector is constructed with neither a key argument nor
  `BALT_REVENUECAT_API_KEY`
- **THEN** the raised error names `BALT_REVENUECAT_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no customers or purchases — including an empty
window — extraction SHALL complete successfully and yield zero record
batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching rows on either stream
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged project SHALL
produce identical batches in the same order, because bounds come from the
window rather than pagination state and ordering is a total order over the
rows themselves.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged project
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors before any batch

Authentication and authorization failures (401/403) SHALL raise errors
identifying the rejected credential or permission; a 404 SHALL name the
configured project id; a 429 SHALL surface the Customer Information domain
rate limit (480 requests per minute) while preserving the original
response; malformed JSON SHALL raise describing the parse failure. All such
failures emit zero batches.

#### Scenario: Rejected API key

- **WHEN** the API answers 401 for a customers request
- **THEN** extraction raises an error that includes the 401 status and the
  endpoint, and zero batches are emitted

#### Scenario: Rate limited

- **WHEN** the API answers 429 with `Retry-After`
- **THEN** the raised error names the rate limit and preserves the original
  response for diagnosis
