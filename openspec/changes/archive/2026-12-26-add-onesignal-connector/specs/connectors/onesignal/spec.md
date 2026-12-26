# connectors/onesignal Delta Spec

## Purpose

Extract fixed-schema, window-bounded device and notification streams from
the OneSignal REST API so balt pipelines can load push inventory and message
history under the same projection, window, idempotency, and failure
obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument. The `devices` stream SHALL emit only subscriptions whose
`created_at` falls in the half-open interval `[start, end)`; the
`notifications` stream SHALL seed its server-side cursor from `window.start`
and emit only messages whose `send_after` falls in `[start, end)`. The
connector MUST NOT read wall-clock time when deriving window bounds; wall
time MAY only pace export polling.

#### Scenario: Half-open device windowing

- **WHEN** extracting `devices` with window `[start, end)` against
  subscriptions created at `start - 1 s`, `start`, and `end`
- **THEN** only the subscription created exactly at `start` is emitted

#### Scenario: Notification boundary messages

- **WHEN** extracting `notifications` with window `[start, end)` against
  messages with `send_after` at `start`, just before `end`, and exactly at
  `end`
- **THEN** the messages at `start` and just before `end` are emitted and the
  message at `end` is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows whose timestamps lie inside
  that historical window

### Requirement: Notifications are walked with the ascending time cursor

The `notifications` extract SHALL request
`GET /notifications` with `time_offset` seeded from `window.start` (one
millisecond earlier, because the cursor excludes messages matching the seed
timestamp exactly), follow `next_time_offset` cursors while pages are
non-empty, and SHALL stop once a message at or after `window.end` is
reached. A message without a `send_after` value SHALL raise naming the
message id with zero batches emitted.

#### Scenario: Cursor walk stops at the window end

- **WHEN** messages exist well past `window.end`
- **THEN** extraction stops at the first message at or after `window.end`
  and does not fetch later pages

#### Scenario: Message without send_after raises

- **WHEN** a message inside the cursor range lacks `send_after`
- **THEN** extraction raises naming the message id and zero batches are
  emitted

### Requirement: Devices come from the asynchronous CSV export

The `devices` extract SHALL request `POST /players/csv_export` for the
configured app, poll the returned `csv_file_url` while it answers 404
(`NoSuchKey`, file still generating), download the gzip CSV when it is
ready, and parse its header-labeled rows. A concurrent export (400), a
disabled export (403), an authentication failure, or a download failure
SHALL raise actionable errors naming the condition; wall-clock time MUST
NOT be used for window bounds anywhere in the flow.

#### Scenario: Export still generating

- **WHEN** the export URL answers 404 `NoSuchKey` on early polls and later
  returns the gzip CSV
- **THEN** the extract waits for the file and proceeds to emit the windowed
  rows

#### Scenario: Another export is already running

- **WHEN** the export request answers 400 because an export is already
  running for the account
- **THEN** extraction raises an error naming that condition and zero batches
  are emitted

### Requirement: Records carry exactly the declared columns

Each emitted row SHALL carry exactly the columns declared by its stream's
`StreamSpec`, projected by column label from the CSV header (`devices`) or
by field name from the JSON message objects (`notifications`): gzip CSV
payloads decompressed first, timestamps converted to tz-aware UTC Arrow
timestamps, multi-valued fields (tags, headings/contents) carried as the
declared string encoding, and undeclared fields dropped, never emitted.

#### Scenario: Extra CSV columns are dropped

- **WHEN** the export CSV contains optional columns the stream does not
  declare
- **THEN** emitted batches carry only the declared columns

#### Scenario: Extra JSON message fields are dropped

- **WHEN** a notification object carries fields the stream does not declare
  (images, segmentation, delivery stats)
- **THEN** emitted batches carry only the declared columns

### Requirement: Schema drift cannot widen or silently null-fill output

Fields that are not declared MUST NOT appear in the output. A declared
column absent from the export CSV header, or a declared field missing from a
message object, SHALL raise an error naming the stream and the column with
zero batches emitted; the connector MUST NOT null-fill missing declared
non-nullable columns.

#### Scenario: Declared CSV column missing raises with zero batches

- **WHEN** the export CSV header lacks a column the stream declares
- **THEN** extraction raises naming the stream and the column and zero
  batches are emitted

#### Scenario: Added source field leaves the stream unchanged

- **WHEN** the export CSV or a message object gains a field not present in
  the declared schema
- **THEN** emitted batches carry only the declared columns

### Requirement: Emission order is deterministic

Rows SHALL be emitted ordered by the stream's window timestamp
(`created_at` for `devices`, `send_after` for `notifications`) ascending,
then by id ascending (NULL ordering before any non-NULL value), regardless
of CSV line order or API page order, so an unchanged window always yields
the same sequence of records.

#### Scenario: Export line order is not trusted

- **WHEN** export CSV lines arrive in arbitrary order
- **THEN** emitted records are ordered by ascending `created_at`, then by
  id

### Requirement: Configuration comes from arguments or environment

The OneSignal app id and REST API key SHALL come from constructor arguments
or the `BALT_ONESIGNAL_APP_ID` and `BALT_ONESIGNAL_REST_API_KEY`
environment variables; constructor arguments SHALL override the
environment, and a missing value SHALL raise naming the offending
`BALT_ONESIGNAL_*` variable. Both endpoints SHALL authenticate with
`Authorization: Key <REST API key>`.

#### Scenario: Constructor overrides environment

- **WHEN** an app id is passed to the constructor while
  `BALT_ONESIGNAL_APP_ID` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** the connector is constructed with neither a key argument nor
  `BALT_ONESIGNAL_REST_API_KEY`
- **THEN** the raised error names `BALT_ONESIGNAL_REST_API_KEY`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no rows — an empty window, an export whose CSV
holds only the header, or a notification range with no messages (including
windows older than OneSignal's message retention) — extraction SHALL
complete successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching rows on either stream
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged app SHALL
produce identical batches in the same order, because bounds come from the
window and `created_at`/`send_after` are immutable timestamps rather than
from cursor or export state.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged app
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors before any batch

HTTP failures during export requests, polling, downloads, or message
pagination SHALL raise errors carrying the status, endpoint, and a body
snippet (401 naming the rejected key, 403 naming disabled exports, 400
naming rule violations), and a failure on any page SHALL abort the whole
extract with zero batches emitted (rows are buffered before emission).

#### Scenario: Rejected API key

- **WHEN** an endpoint answers 401 for a request
- **THEN** extraction raises an error that includes the 401 status and the
  endpoint, and zero batches are emitted

#### Scenario: Failure on a later page emits nothing

- **WHEN** the first message page parses but a later cursor request fails
- **THEN** zero batches are emitted and the error preserves the failing
  response
