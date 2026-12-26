# connectors/github Specification

## Purpose

Extracts fixed-schema, window-bounded streams of GitHub repository issues
from the GitHub REST API so balt pipelines can load issue activity into
Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the issues endpoint as `since` in ISO 8601 format,
and enforce the half-open interval `[start, end)` on each issue's
`updated_at` during batch construction, regardless of the API's `since`
boundary semantics.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against issues updated at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the issues updated at 10:00 and 11:59 are emitted

#### Scenario: Boundary issues are decided by the connector

- **WHEN** the API returns an issue whose `updated_at` equals the window start or the window end
- **THEN** the issue at the start is emitted and the issue at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the issues updated inside that historical window

### Requirement: Pagination covers the entire window

The connector SHALL follow the `Link` header's `rel="next"` relation until
no further page exists or every remaining issue is outside the window, so
issues beyond the first page are still emitted.

#### Scenario: Window spanning multiple pages

- **WHEN** a window matches more issues than one page returns
- **THEN** extraction follows every `next` link and emits all matching issues

#### Scenario: Early stop at the window end

- **WHEN** a fetched page contains its first issue with `updated_at` at or after the window end
- **THEN** extraction emits the in-window issues from earlier pages and requests no further pages

### Requirement: Pull requests are excluded from the issues stream

GitHub's issues endpoints return pull requests alongside issues. The
connector SHALL drop every item carrying the `pull_request` key so the
`issues` stream contains issues only; this filtering is part of the stream
definition, not schema drift.

#### Scenario: Pull request inside the window

- **WHEN** a returned item in the window has a `pull_request` key
- **THEN** the item is not emitted and the rest of the window is unaffected

#### Scenario: Issue and pull request updated together

- **WHEN** a plain issue and a pull request both match the window
- **THEN** only the plain issue appears in the emitted batches

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`
for the configured repository. Response fields that are not declared MUST
NOT appear in the output, and a declared field absent from a successful
response SHALL raise an error identifying the stream and the field before
any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** GitHub returns additional issue fields beyond those declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every issue in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `closed_at`) is present in the response structure but absent from some issues
- **THEN** extraction succeeds and those issues emit NULL for that field

### Requirement: Configuration comes from arguments or environment

The token SHALL come from a constructor argument or the
`BALT_GITHUB_TOKEN` environment variable, and the repository SHALL come from
a constructor argument or `BALT_GITHUB_REPOSITORY`; the connector MUST NOT
hardcode credentials. Missing configuration SHALL raise an error naming the
missing setting.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without a token and `BALT_GITHUB_TOKEN` is set
- **THEN** extraction authenticates using that value

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_GITHUB_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no token in arguments or environment
- **THEN** extraction raises an error naming the missing setting

#### Scenario: Unknown stream

- **WHEN** extract is called with a stream name the connector does not provide
- **THEN** the connector raises an error listing the configured stream names

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no issues, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no issues updated in it
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit issues ordered by `updated_at` ascending with `id`
as the tie-break so repeated extraction of the same window against an
unchanged source produces identical batches, even when several issues share
the same `updated_at` second.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

#### Scenario: Equal timestamps stay ordered

- **WHEN** two issues in the window share the same `updated_at`
- **THEN** they are emitted in ascending `id` order in every run

### Requirement: API failures raise actionable errors

Non-2xx responses (including 401 bad credentials, 403 rate limits, 404
unknown repository, and 422 validation failures), transport-level failures,
and malformed JSON payloads SHALL raise an error that includes the HTTP
status and the API's `message` where present; no partial batches SHALL be
emitted from a failed page.

#### Scenario: Rejected credentials

- **WHEN** the API responds with 401 and a bad-credentials message
- **THEN** extraction raises an error including the status and message

#### Scenario: Rate limited

- **WHEN** the API responds with 403 and a rate-limit message
- **THEN** extraction raises an error including the status and message

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON array
- **THEN** extraction raises an error describing the parse failure instead of emitting batches
