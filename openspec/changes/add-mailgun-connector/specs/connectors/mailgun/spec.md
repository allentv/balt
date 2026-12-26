# connectors/mailgun Delta Spec

## Purpose

Extract fixed-schema, window-bounded `events` and `messages` streams from
the Mailgun Events and Messages APIs so balt pipelines can load email
delivery records into Iceberg, Delta, or flat files under the same
projection, window, idempotency, and failure obligations as the other
connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: the `begin`/`end` query parameters SHALL be epoch-second
derivatives of `window.start`/`window.end` chosen to cover the window, and
every returned record SHALL be re-checked against the half-open interval
`[start, end)` on its `timestamp`, so the API's inclusive boundary
semantics cannot widen the window. The connector MUST NOT read wall-clock
time when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records
  timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Inclusive API bounds are re-narrowed client-side

- **WHEN** the API returns a record whose timestamp equals the window end
  because `end` is inclusive
- **THEN** that record is not emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical
  window

### Requirement: Pagination covers the entire window

The connector SHALL follow the `paging.next` URL returned by each
successful page until no next page is reported, issuing each next-page URL
verbatim, so records beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more records than one page returns
- **THEN** extraction follows every `paging.next` URL and emits all
  matching records

#### Scenario: Last page ends pagination

- **WHEN** a response contains no `paging.next`
- **THEN** extraction stops without issuing further requests

### Requirement: Streams are fixed and declared up front

The connector SHALL expose exactly the streams `events` and `messages`,
declared as module-level fixed schemas before any extraction; it MUST NOT
introspect the API to discover streams or columns. Extracting a stream name
that is not declared SHALL raise an error listing the declared stream
names.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: Streams require no caller bindings

- **WHEN** the connector is constructed with only credentials and the
  domain
- **THEN** `streams()` returns the declared `events` and `messages` specs
  without contacting the API

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by each
`StreamSpec.schema`, parsing fractional epoch-second timestamps as
tz-aware UTC. Nested payload values (such as `message.headers`) SHALL be
projected onto their declared flat columns. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from
every record of a successful response SHALL raise an error identifying the
stream and the field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional record fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every record in a successful
  response
- **THEN** extraction raises an error identifying that field and emits zero
  batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `severity`, which only
  failures carry) is absent from some records
- **THEN** extraction succeeds and those records emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The API key SHALL come from a constructor `api_key` argument or the
`BALT_MAILGUN_API_KEY` environment variable, the domain from a constructor
`domain` argument or `BALT_MAILGUN_DOMAIN`, and the base URL from a
constructor `api_base` argument or `BALT_MAILGUN_API_BASE`, defaulting to
`https://api.mailgun.net`. Missing configuration SHALL raise an error
naming the missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without `api_key`/`domain` and
  `BALT_MAILGUN_API_KEY`/`BALT_MAILGUN_DOMAIN` are set
- **THEN** extraction authenticates with those values and targets the
  configured domain

#### Scenario: Constructor overrides environment

- **WHEN** `api_key` or `domain` is passed to the constructor while the
  corresponding environment variable is also set
- **THEN** the constructor value is used

#### Scenario: EU region uses the EU base URL

- **WHEN** `BALT_MAILGUN_API_BASE` is `https://api.eu.mailgun.net`
- **THEN** extraction issues every request against that host

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no domain in arguments or
  environment
- **THEN** extraction raises an error naming `BALT_MAILGUN_DOMAIN`

### Requirement: The API key authenticates without entering URLs

The API key SHALL be sent as HTTP Basic credentials with username `api` on
every request, and MUST NOT appear in any request URL or query string.

#### Scenario: Key sent as Basic credentials

- **WHEN** extraction issues any request
- **THEN** the request carries Basic authorization for the username `api`
  built from the configured key, and the key appears only in that header

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and yield zero record batches whose schema equals `StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no events or messages
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged domain SHALL
produce identical batches in the same order, because records SHALL be
emitted ordered by ascending `timestamp` and then ascending `id` within
equal timestamps, regardless of page arrival order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged domain
- **THEN** both runs emit the same batches in the same order

#### Scenario: Page arrival order does not leak into the stream

- **WHEN** API pages arrive in an order inconsistent with `timestamp`
- **THEN** emitted records are still ordered by `(timestamp, id)`
  ascending

### Requirement: API failures raise actionable errors

Non-2xx responses (including `401` bad credentials and `404` unknown
domain), malformed JSON payloads, and responses missing the expected record
list SHALL raise an error that includes the HTTP status, endpoint, or
parse context needed for diagnosis; no partial batches SHALL be emitted
from a failed extract.

#### Scenario: Rejected credentials

- **WHEN** the API responds `401` for a bad API key
- **THEN** extraction raises an error including the status and the API's
  error message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON
  object
- **THEN** extraction raises an error describing the parse failure instead
  of emitting batches
