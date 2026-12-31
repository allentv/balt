# connectors/jenkins Specification

## Purpose

Extracts fixed-schema, window-bounded streams of Jenkins builds from the
Jenkins remote access API so balt pipelines can load CI build history into
Iceberg, Delta, or flat files.

## Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and enforce the half-open interval `[start, end)` on each build's
`timestamp` (converted from epoch milliseconds to UTC) while building
batches. No wall-clock time may influence which builds are extracted.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against builds with timestamps 09:59, 10:00, 11:59, and 12:00
- **THEN** only the builds at 10:00 and 11:59 are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the builds whose timestamps fall inside that historical window

### Requirement: Job selection by name pattern

The connector SHALL enumerate the controller's top-level jobs and extract
builds only from jobs whose name matches the configured `fnmatch` pattern
(default: every top-level job). Matched jobs SHALL be processed in ascending
name order, and a job list that matches nothing yields an empty extraction
rather than an error.

#### Scenario: Pattern selects a subset of jobs

- **WHEN** the job pattern is `deploy-*`
- **THEN** only jobs whose names match `deploy-*` contribute builds, in ascending name order

#### Scenario: Pattern matches no jobs

- **WHEN** no top-level job name matches the pattern
- **THEN** extraction completes and yields zero batches with the declared schema

### Requirement: Pagination covers the entire window

For each matched job the connector SHALL page the newest-first build list
with tree range specifiers, skip builds at or after the window end, collect
builds inside the window, and stop at the first build older than the window
start (or when the list is exhausted), so every build in the window is
emitted exactly once and no page older than the window is requested.

#### Scenario: Window deep in a job's history

- **WHEN** the window lies far below a job's most recent builds
- **THEN** extraction pages newest-first until it crosses the window start and requests no pages older than the window

#### Scenario: Builds newer than the window are skipped

- **WHEN** a job has builds with timestamps at or after the window end
- **THEN** those builds are skipped while scanning continues until the window start is crossed

#### Scenario: Window spanning multiple pages

- **WHEN** the in-window builds of a job span more than one page
- **THEN** extraction follows every needed page and emits all matching builds exactly once in the declared order

### Requirement: Projection is driven by the declared schema

The connector SHALL emit exactly the fields declared by `StreamSpec.schema`,
adding the source job name as the `job` column. Response fields that are not
declared MUST NOT appear in the output, and a declared field absent from a
successful response SHALL raise an error identifying the stream and the
field before any batch is emitted.

#### Scenario: Source gains a field

- **WHEN** the API returns additional build fields beyond those declared (for example `_class` or `actions`)
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared field missing from the response

- **WHEN** a declared field is absent from every build in a successful response
- **THEN** extraction raises an error identifying that field and emits zero batches

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field (such as `result` or `description`) is present in the response structure but null for some builds
- **THEN** extraction succeeds and those builds emit NULL for that field

### Requirement: Configuration comes from arguments or environment

Controller URL, user, and API token SHALL come from constructor arguments
or the `BALT_JENKINS_URL`, `BALT_JENKINS_USER`, and `BALT_JENKINS_TOKEN`
environment variables; the connector MUST NOT hardcode credentials. Missing
configuration SHALL raise an error naming the missing environment variable.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without credentials and all three environment variables are set
- **THEN** extraction authenticates using those values

#### Scenario: Constructor overrides environment

- **WHEN** a token is passed to the constructor while `BALT_JENKINS_TOKEN` is also set
- **THEN** the constructor token is used

#### Scenario: Missing configuration

- **WHEN** extraction is attempted with no URL, user, or token in arguments or environment
- **THEN** extraction raises an error naming the missing `BALT_JENKINS_*` variable

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no builds, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no builds
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit builds ordered by job name ascending and then by
build number ascending, so repeated extraction of the same window against
an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged source
- **THEN** both runs emit the same batches in the same order

### Requirement: Extraction performs only read-only requests

Extraction SHALL issue only HTTP GET requests and MUST NOT request a CSRF
crumb, trigger builds, or mutate any Jenkins state.

#### Scenario: Read-only traffic

- **WHEN** a window is extracted against a configured controller
- **THEN** every request sent is a GET carrying HTTP Basic credentials, and no crumb issuer endpoint is called

### Requirement: API failures raise actionable errors

Authentication failures (401/403), other non-2xx responses, and malformed
JSON payloads SHALL raise an error including the HTTP status or parse
failure context; connection-level failures SHALL raise `ConnectionError`
chained from the original transport error. No partial batches SHALL be
emitted from a failed fetch.

#### Scenario: Rejected credentials

- **WHEN** Jenkins responds with 401 to an API request
- **THEN** extraction raises an error including status 401 and the endpoint

#### Scenario: Malformed payload

- **WHEN** a 200 response contains a body that is not the expected JSON object
- **THEN** extraction raises an error describing the parse failure instead of emitting batches

#### Scenario: Connection failure preserves the original error

- **WHEN** the controller is unreachable at the configured URL
- **THEN** extraction raises `ConnectionError` with the original transport error as its cause
