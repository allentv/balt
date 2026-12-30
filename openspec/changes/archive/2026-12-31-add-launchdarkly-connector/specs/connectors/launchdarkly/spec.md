# connectors/launchdarkly Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams of feature flags, environment
configuration, and audit-log events from the LaunchDarkly REST API so balt
pipelines can load flag inventory and change history into Iceberg, Delta, or
flat files under the same projection, window, idempotency, and failure
obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose stream time field — `creationDate` for
`flags`, the entry `date` for `audit_events`, the audit-correlated
`changed_at` for `environments` — falls in the half-open interval
`[start, end)`. The client-side half-open check SHALL be authoritative over
any server bound semantics, and the connector MUST NOT read wall-clock time
when deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the exact client-side check

- **WHEN** a record's time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Record with a missing or unparsable time value is excluded

- **WHEN** a returned record has no parseable value for the stream's time field
- **THEN** the record is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Audit requests carry window-derived bounds

Audit-backed requests SHALL send epoch-millisecond `after`/`before` bounds
computed solely from the window: `after = start − 1` (so an entry at exactly
`window.start` remains reachable at millisecond precision) and
`before = end`. Bounds MUST NOT be omitted in favor of server defaults.

#### Scenario: Audit request bounds are inclusive of the start millisecond

- **WHEN** an audit request is built for window `[start, end)`
- **THEN** it carries `after = start − 1` and `before = end` in epoch milliseconds, both derived only from the window

### Requirement: Environments are selected by in-window audit events

Because environment objects carry no timestamp of their own, the connector
SHALL emit an environment row only when that environment's own resource has
at least one audit event in the window: an entry marks an environment when
one of its `target.resources` specifiers has `env/<key>` as its terminal
segment. The row SHALL carry the environment's current configuration with
`changed_at` set to the latest in-window audit event time for that key.

#### Scenario: Environment changed in the window is emitted

- **WHEN** an environment's resource has an audit event inside the window
- **THEN** the environment's current configuration is emitted with `changed_at` equal to its latest in-window audit time

#### Scenario: Flag change inside an environment does not mark the environment

- **WHEN** the only in-window entries target `proj/P:env/E:flag/F`
- **THEN** environment `E` is not emitted by the `environments` stream (the entries still appear in `audit_events`)

#### Scenario: Environment with no in-window event is not emitted

- **WHEN** the window contains no audit event for an environment
- **THEN** that environment does not appear in the `environments` stream

#### Scenario: Multiple in-window changes collapse to one row

- **WHEN** an environment changes three times inside the window
- **THEN** exactly one row is emitted, with `changed_at` set to the latest of the three event times

#### Scenario: Entry with no parseable specifier marks nothing

- **WHEN** an in-window audit entry carries no `target.resources` specifier with an `env/<key>` terminal segment
- **THEN** no environment is marked by that entry, and the entry still appears in `audit_events`

### Requirement: Environment SDK keys are never emitted

The connector MUST NOT emit environment SDK keys (`apiKey`, `mobileKey`) in
any batch; only the declared columns SHALL ever leave the API response path.

#### Scenario: SDK keys are dropped

- **WHEN** the environments endpoint returns `apiKey` and `mobileKey` values
- **THEN** emitted batches carry only the declared columns and contain neither key

### Requirement: Pagination covers the entire window

The connector SHALL page through every endpoint until exhaustion: flags via
`limit`/`offset` until `items` is empty or `offset` reaches `totalCount`;
audit and environment requests via the response's `_links.next` link until it
is absent. Records beyond the first page SHALL be emitted, and a page fetched
beyond the last SHALL terminate without an extra request.

#### Scenario: Window spanning multiple audit pages

- **WHEN** a window matches more audit entries than one page of 20 returns
- **THEN** extraction follows every `_links.next` link and emits all matching entries

#### Scenario: Flag paging stops at the end of the list

- **WHEN** a flags page returns an empty `items` array (or `offset` reaches `totalCount`)
- **THEN** extraction ends without requesting further pages

### Requirement: Fixed streams are declared, never introspected

`streams()` SHALL return exactly the fixed `flags`, `environments`, and
`audit_events` streams with their declared schemas; the connector MUST NOT
introspect the account to discover streams or columns. Only declared columns
SHALL be emitted; source fields that are not declared MUST NOT appear in the
output; a declared column absent from every record of a fetched page SHALL
raise an error identifying the stream and column before any batch is
emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records carry fields not present in the declared schema (`_version`, `relatedFlag`, `_accountId`, …)
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from every record of a fetched page
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `flags`, `environments`, or `audit_events`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Configuration comes from arguments or environment

The API token SHALL come from a constructor argument or the
`BALT_LAUNCHDARKLY_API_TOKEN` environment variable, and the project key from
a constructor argument or `BALT_LAUNCHDARKLY_PROJECT_KEY`, with constructor
values taking precedence. Configuration errors SHALL name the environment
variable that would resolve the problem. Every request SHALL authenticate by
sending the token verbatim in the `Authorization` header (no scheme prefix)
and SHALL carry `LD-API-Version: 20240415`.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without arguments and both `BALT_LAUNCHDARKLY_*` variables are set
- **THEN** extraction authenticates with those values and addresses the configured project

#### Scenario: Constructor overrides environment

- **WHEN** an API token is passed to the constructor while `BALT_LAUNCHDARKLY_API_TOKEN` is also set
- **THEN** the constructor value is used

#### Scenario: Missing configuration names the environment variable

- **WHEN** no token or project key is available from arguments or environment
- **THEN** the raised error names the missing `BALT_LAUNCHDARKLY_*` variable

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records on any stream
- **THEN** each stream completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against an unchanged account SHALL
produce identical batches in the same order: rows sort by `key` for
`flags`/`environments` and by `(date, id)` for `audit_events`, and JSON
columns SHALL be serialized canonically.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged account
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors without in-process retry

HTTP 401/403 responses SHALL raise an error including the API's error code
and the likely authentication/scope causes; HTTP 429 SHALL raise an error
including the `rate_limited` message with no automatic retry; connection
failures SHALL raise a chained `ConnectionError` preserving the original;
malformed or wrong-shape JSON SHALL raise naming the endpoint. No partial
batches SHALL be emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API answers with HTTP 401 and code `unauthorized`
- **THEN** extraction raises an error including the code and the invalid-token cause, with zero batches emitted

#### Scenario: Rate limited response is actionable

- **WHEN** the API answers with HTTP 429 and code `rate_limited`
- **THEN** the raised error includes the rate-limit message and no retry is attempted

#### Scenario: Server unreachable

- **WHEN** the network refuses the request to `app.launchdarkly.com`
- **THEN** extraction raises a chained `ConnectionError` that preserves the original failure
