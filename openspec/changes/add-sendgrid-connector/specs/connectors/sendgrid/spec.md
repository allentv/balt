# connectors/sendgrid Delta Spec

## Purpose

Extract fixed-schema, window-bounded `messages`, `stats`, and `bounces`
streams from the SendGrid Messages, Stats, and Suppression APIs so balt
pipelines can load email activity, daily statistics, and bounce
suppressions into Iceberg, Delta, or flat files under the same projection,
window, idempotency, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: request query filters SHALL be window-derived, every returned
record SHALL be re-checked against the half-open interval `[start, end)`
on its window timestamp (`last_event_time`, the UTC-midnight instant of
`date`, or `created`), and the connector MUST NOT read wall-clock time
when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records
  timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Inclusive API bounds are re-narrowed client-side

- **WHEN** the API returns a record at the window boundary because
  `BETWEEN`/`start_time`/`end_time` are inclusive
- **THEN** the record at the window start is emitted and the record at the
  window end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical
  window

#### Scenario: Daily stats rows are windowed by their day

- **WHEN** extracting a day-aligned window `[day, day+1)`
- **THEN** exactly that day's `stats` row is emitted

### Requirement: Offset pagination covers the bounces window

The bounces stream SHALL follow `limit`/`offset` pagination until a page
returns fewer than `limit` records, so records beyond the first page are
still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more bounces than one page returns
- **THEN** extraction follows `offset` pages until a short page and emits
  all matching records

### Requirement: Messages windows are covered without endpoint pagination

Because the messages endpoint offers no offset or cursor pagination, the
connector SHALL recursively split a query's time sub-range whenever that
query returns exactly `limit` records, and SHALL emit only from
sub-ranges whose queries return fewer than `limit` records. A sub-range
that still returns a full page at its finest split SHALL raise an error
naming the stream and the range, with zero batches emitted.

#### Scenario: Full page triggers a split, not truncation

- **WHEN** a messages query returns exactly `limit` records
- **THEN** the query's time sub-range is split and both halves are queried
  so no in-window record is dropped

#### Scenario: Window denser than one page of messages

- **WHEN** a single-millisecond sub-range still returns exactly `limit`
  messages
- **THEN** extraction raises an error naming the stream and the sub-range,
  and emits zero batches

### Requirement: Streams are fixed and declared up front

The connector SHALL expose exactly the streams `messages`, `stats`, and
`bounces`, declared as module-level fixed schemas before any extraction; it
MUST NOT introspect the API to discover streams or columns. Extracting a
stream name that is not declared SHALL raise an error listing the declared
stream names.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Streams require no caller bindings

- **WHEN** the connector is constructed with only API credentials
- **THEN** `streams()` returns the declared `messages`, `stats`, and
  `bounces` specs without contacting the API

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by each
`StreamSpec.schema`, parse timestamps (`last_event_time`, `created`, the
calendar `date`) as tz-aware UTC values, and flatten the declared `stats`
metric columns from each day's `metrics` object. Response fields that are
not declared MUST NOT appear in the output, and a declared field absent
from every record of a successful response SHALL raise an error
identifying the stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field (including a declared `stats` metric) is absent
  from every record in a successful response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `subject`) is absent from
  some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor `api_key` argument or the
`BALT_SENDGRID_API_KEY` environment variable, and SHALL be sent as
`Authorization: Bearer …`. The base URL SHALL come from a constructor
`base_url` argument or `BALT_SENDGRID_BASE_URL`, defaulting to
`https://api.sendgrid.com`. The connector MUST NOT hardcode credentials;
missing configuration SHALL raise an error naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without `api_key` and
  `BALT_SENDGRID_API_KEY` is set
- **THEN** extraction authenticates using that value in the Bearer
  authorization header

#### Scenario: Constructor overrides environment

- **WHEN** `api_key` or `base_url` is passed to the constructor while the
  corresponding environment variable is also set
- **THEN** the constructor value is used

#### Scenario: EU account uses the EU base URL

- **WHEN** `BALT_SENDGRID_BASE_URL` is `https://api.eu.sendgrid.com`
- **THEN** extraction issues every request against that host

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no key in arguments or environment
- **THEN** extraction raises an error naming `BALT_SENDGRID_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no messages, no stats day, and
  no bounces
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged account SHALL
produce identical batches in the same order: `messages` records SHALL be
emitted ordered by ascending `last_event_time` then ascending `msg_id`,
`stats` rows by ascending `date`, and `bounces` records by ascending
`created` then ascending `email`, regardless of page arrival order or how
time-slicing split the queries.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

#### Scenario: Time-slicing does not change the result

- **WHEN** a window is emitted through different split points across runs
  against an unchanged account
- **THEN** both runs emit the same records exactly once, in the declared
  order

### Requirement: API failures raise actionable errors

Non-2xx responses (including `403` when the account lacks the Email
Activity feature or an endpoint's required permission), malformed JSON
payloads, and responses missing the expected record list SHALL raise an
error that includes the HTTP status, endpoint, or parse context needed for
diagnosis; no partial batches SHALL be emitted from a failed extract.

#### Scenario: Feature not enabled

- **WHEN** the account cannot access the Email Activity messages endpoint
- **THEN** extraction raises an error including the `403` status and the
  API's error body, naming the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  structure
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
