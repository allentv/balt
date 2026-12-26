# connectors/twilio Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of Twilio account usage records
and message logs from the Twilio REST API so balt pipelines can load messaging
cost and delivery data into Iceberg, Delta, or flat files under the same
projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and MUST NOT read wall-clock time when deriving window bounds.
Server-side date filters SHALL be computed from the window, and the exact
half-open `[start, end)` decision SHALL be made client-side on each row's
declared timestamp.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)` against rows timestamped 2025-12-31, 2026-01-01, 2026-01-02, and 2026-01-03
- **THEN** only the rows timestamped inside the window are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows inside that historical window

### Requirement: Usage records use day-granularity window mapping

The `usage_records` stream SHALL request the daily usage-record subresource
with inclusive GMT `StartDate`/`EndDate` bounds derived from the window's
dates (over-fetching at most the boundary days), and a row SHALL be emitted
only when its `start_date`, interpreted as UTC midnight, lies in the
half-open interval `[start, end)`. The connector MUST NOT fabricate sub-day
rows.

#### Scenario: Inclusive query bounds never leak into the result

- **WHEN** the date range returns the window's end day because `EndDate` is inclusive
- **THEN** the end day's rows are dropped when the window ends at that day's midnight

#### Scenario: Sub-day window selects by row timestamp

- **WHEN** extracting with a window that starts mid-day and ends the same day
- **THEN** the daily record whose day precedes the window is not emitted, and no partial-day row is synthesized

#### Scenario: Historical window is independent of the current time

- **WHEN** a usage window fully in the past is extracted later
- **THEN** `StartDate`/`EndDate` are the window's dates, not dates relative to today

### Requirement: Messages are selected on their sent timestamp

The `messages` stream SHALL request the messages list with the Messages
resource's date filters (`DateSent>=`/`DateSent<=`, day bounds derived from
the window) and SHALL emit a message only when its parsed `date_sent` lies
in the half-open interval `[start, end)`. Messages with no `date_sent`
MUST NOT be emitted. `date_created` SHALL be carried as a declared column
but MUST NOT drive window selection, because the Messages list exposes no
`DateCreated` filter.

#### Scenario: Server-side date bounds are derived from the window

- **WHEN** extracting the messages stream with window `[2026-01-01, 2026-01-03)`
- **THEN** the request carries day bounds for those dates and exact filtering happens client-side on `date_sent`

#### Scenario: Message created inside but sent outside the window

- **WHEN** a message has `date_created` inside the window but `date_sent` outside it
- **THEN** the message is not emitted

#### Scenario: Message with no sent timestamp is not emitted

- **WHEN** a queued or canceled message has a null `date_sent`
- **THEN** the message is not emitted and the extract still completes

### Requirement: Each declared stream reads its own endpoint

The `usage_records` stream SHALL be served by the daily usage-records
subresource (`/2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json`)
and the `messages` stream by the messages list
(`/2010-04-01/Accounts/{AccountSid}/Messages.json`). An extract with a
stream name that was not declared SHALL raise an error listing the declared
stream names.

#### Scenario: Stream selects its endpoint

- **WHEN** the `usage_records` stream is extracted
- **THEN** the request targets the daily usage-records subresource and not the messages list

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Pagination follows Twilio's page links to the end

The connector SHALL follow `next_page_uri` (resolved against the Twilio API
host, without re-attaching the original query string) until it is absent, so
records beyond the first page are still emitted. A failure on any later page
SHALL abort the extraction with zero batches rather than emit the pages
collected so far.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every `next_page_uri` and emits every matching record exactly once

#### Scenario: Failed page aborts cleanly

- **WHEN** a later page request fails
- **THEN** extraction raises an error and emits zero batches

### Requirement: Projection is driven by the declared schema

The connector SHALL parse only the fields declared by `StreamSpec.schema`
for the configured stream: undeclared response fields MUST NOT appear in the
output, and a declared field absent from a successful response SHALL raise
an error identifying the stream and the field before any batch is emitted.
String-encoded numbers (prices) SHALL be emitted as the declared Arrow
types.

#### Scenario: Source gains a field

- **WHEN** the API returns record or message fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from a row in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: String-encoded prices

- **WHEN** the API returns `price` as a decimal string
- **THEN** emitted batches contain a numeric value matching the declared schema

### Requirement: Configuration comes from arguments or environment

The account sid and auth token SHALL come from constructor arguments or the
`BALT_TWILIO_ACCOUNT_SID` and `BALT_TWILIO_AUTH_TOKEN` environment
variables; the connector MUST NOT hardcode credentials. Requests SHALL
authenticate with HTTP Basic credentials derived from the account sid and
auth token, and missing configuration SHALL raise an error naming the
missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and both environment variables are set
- **THEN** extraction authenticates with `Authorization: Basic` against the configured account's endpoints

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_TWILIO_AUTH_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no auth token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records for the requested stream, extraction
SHALL complete successfully and yield zero record batches whose schema
equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no in-window records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit rows in a stable total order — usage records by
ascending (`start_date`, `category`), messages by ascending (`date_sent`,
`sid`) — so repeated extraction of the same window against an unchanged
source produces identical batches in the same order, regardless of the
API's default page ordering.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Twilio error payloads (carrying `code` and `message`, e.g. authentication
failures), HTTP-level failures, and malformed JSON bodies SHALL raise an
error that includes the reported code, status, and message; no partial
batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with HTTP 401 and error code 20003
- **THEN** extraction raises an error including the code and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON structure
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
