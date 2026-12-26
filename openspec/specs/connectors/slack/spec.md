# connectors/slack Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Slack channel messages from
the Slack Web API so balt pipelines can load channel history into Iceberg,
Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to `conversations.history` as `oldest`/`latest`, and
enforce the half-open interval `[start, end)` on each message's timestamp
during batch construction, regardless of the API's boundary flag semantics.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against messages at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the messages at 10:00 and 11:59 are emitted

#### Scenario: Boundary messages are decided by the connector

- **WHEN** the API returns a message whose timestamp equals the window start or the window end
- **THEN** the message at the start is emitted and the message at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the messages inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow `response_metadata.next_cursor` pagination until
Slack reports no further cursor, so messages beyond the first page are still
emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more messages than one page returns
- **THEN** extraction follows every cursor and emits all matching messages

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for the configured channel. Response fields that are not declared MUST NOT
appear in the output, and a declared field absent from a successful response
SHALL raise an error identifying the stream and the field before any batch is
emitted.

#### Scenario: Source gains a field

- **WHEN** Slack returns additional message fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every message in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `thread_ts`) is present in the response structure but absent from some messages
- **THEN** extraction succeeds and those messages emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The bot token SHALL come from a constructor argument or the
`BALT_SLACK_BOT_TOKEN` environment variable, and the stream-to-channel
mapping SHALL be declared by the constructor; the connector MUST NOT hardcode
credentials. Missing configuration SHALL raise an error naming the missing
setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_SLACK_BOT_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_SLACK_BOT_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name that was not configured
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no messages, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no messages
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Although the API returns messages newest-first, the connector SHALL emit
messages ordered by timestamp ascending so repeated extraction of the same
window against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors

Slack `ok: false` responses (including `invalid_auth` and `channel_not_found`),
HTTP-level failures, and malformed JSON payloads SHALL raise an error that
includes the reported error code or failure context; no partial batches SHALL
be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with `ok: false` and `invalid_auth`
- **THEN** extraction raises an error including the error code

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
