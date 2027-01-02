# logging Delta Specification

## Purpose

Defines balt's library logging behavior: silent by default, lifecycle
records (window, target, rows, durations) emitted when the host application
configures the `balt` logger, and a hard no-secrets rule for every record.

## ADDED Requirements

### Requirement: Importing balt configures no logging

Importing the `balt` package MUST NOT add handlers, set levels, or
otherwise configure logging for the embedding application, and MUST NOT
emit any record on its own. With no host configuration, balt's log output
MUST be empty — configuring logging is entirely the host's decision.

#### Scenario: Fresh import emits nothing and touches no configuration

- **WHEN** a fresh Python process imports `balt` without configuring logging
- **THEN** no record is emitted and the root logger's handlers and level are unchanged

### Requirement: Every record belongs to the balt logger hierarchy

Every record balt emits MUST come from a logger named under `balt.`
(e.g. `balt.writers.files`, `balt.connectors.postgres`), so a host can
select balt's records with a single logger name and tune them without
touching third-party loggers.

#### Scenario: Configured handler receives only balt-namespaced records

- **WHEN** the host configures a handler on the `balt` logger and runs a load
- **THEN** every record the load produces has a name equal to `balt` or starting with `balt.`
- **AND** no record is emitted through loggers outside that hierarchy

### Requirement: Writers log each load's lifecycle at INFO

Every writer SHALL emit exactly one `INFO` record when a load completes,
carrying the target relation, the write mode, the row count, the batch
count, and the elapsed seconds for that load. An empty load (zero rows)
MUST still produce the record with a row count of zero. Per-batch progress,
if any, MUST be emitted at `DEBUG` — a host at INFO level sees one record
per load, not one per batch.

#### Scenario: Completed load logs target, mode, rows, and duration

- **WHEN** a writer completes a load of 3 batches / 40 rows into target `events` with mode `overwrite_partition`
- **THEN** one `INFO` record is emitted naming `events`, `overwrite_partition`, 40 rows, 3 batches, and a non-negative elapsed time in seconds

#### Scenario: Empty load still logs with zero rows

- **WHEN** a writer completes a load whose batches contain zero rows
- **THEN** one `INFO` record is emitted with row count 0 and batch count as produced

#### Scenario: Batch detail stays below INFO

- **WHEN** the host's configured level is `INFO`
- **THEN** no per-batch progress record from a writer is emitted

### Requirement: Connectors log the extraction window at entry

Every connector's `extract()` SHALL emit one `INFO` record on entry
carrying the stream name and the window bounds (`window.start` and
`window.end`, timezone-aware UTC values), before any source data is read.
A zero-row window MUST still log the bounds it was asked for.

#### Scenario: Extract entry names the stream and bounds

- **WHEN** `extract("events", window)` is called with a window from
  2026-01-01T00:00:00Z to 2026-01-02T00:00:00Z
- **THEN** one `INFO` record is emitted containing the stream name `events`
  and both window bounds as UTC instants

#### Scenario: Window is logged even when the source has no rows

- **WHEN** the extraction window contains no source rows
- **THEN** the entry record is still emitted with the requested bounds

### Requirement: The vendor-CLI seam logs execution context

Every command run through the shared vendor-CLI wrapper SHALL emit a
`DEBUG` record naming the binary invoked and the elapsed seconds on
success. Failure behavior is unchanged: a missing binary still raises
`FileNotFoundError` naming it, and a non-zero exit still raises
`CliExecutionError` including captured stderr — the log line adds context
and never replaces the exception.

#### Scenario: Successful command logs binary and duration

- **WHEN** a vendor CLI command exits 0
- **THEN** one `DEBUG` record is emitted naming the binary and a non-negative elapsed time

#### Scenario: Failed command still raises unchanged

- **WHEN** a vendor CLI command exits non-zero
- **THEN** `CliExecutionError` is raised including captured stderr, exactly as before this change

### Requirement: No log record contains secrets

Every record balt emits MUST NOT contain a password, token, API key,
private key, session identifier, or a URI that embeds credentials. Records
MAY name hosts, databases, schemas, tables, streams, windows, counts and
durations — the identifying details an operator needs, never the material
that grants access. This holds at every level.

#### Scenario: Load against a password-authenticated target leaks nothing

- **WHEN** a writer or connector authenticates with a known password and all
  balt loggers are configured at `DEBUG` with a capturing handler
- **THEN** no emitted record's formatted output contains the password, any
  token or key material provided to the load, or a credential-bearing URI
