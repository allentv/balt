# connectors/app-store-connect Delta Spec

## Purpose

Extract fixed-schema, window-bounded App Store sales and subscription daily
reports from the App Store Connect salesReports endpoint so balt pipelines
can load Apple revenue data under the same projection, window, idempotency,
and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument: it SHALL request the DAILY report for every calendar day
intersecting the window using `filter[reportDate]=YYYY-MM-DD` derived from
the window, and SHALL emit only rows whose report day falls in the half-open
interval `[start, end)` (a day's UTC midnight must be at or after `start`
and strictly before `end`). The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[2026-01-01T00:00Z, 2026-01-03T00:00Z)`
  against daily reports for 2025-12-31, 2026-01-01, 2026-01-02, and
  2026-01-03
- **THEN** only the rows of the 2026-01-01 and 2026-01-02 reports are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the rows whose report day lies inside
  that historical window

#### Scenario: Sub-day window inside one report day

- **WHEN** the window starts and ends within the same UTC report day
- **THEN** rows of that day whose UTC midnight lies outside the window are
  not emitted

### Requirement: A date without a published report yields no rows, not an error

A `404` response for a requested `reportDate` SHALL be treated as "no report
published for that date" and yield zero rows for that date, while the other
requested dates are still extracted. Because daily reports publish after
midnight Pacific, a window covering a not-yet-published day SHALL complete
successfully with that day absent.

#### Scenario: One date has no report yet

- **WHEN** extracting a three-day window where the newest day's report
  returns 404 and the other two days return reports
- **THEN** the extract completes without error and emits only the rows of the
  two published days

#### Scenario: Entire window unpublished

- **WHEN** every requested date returns 404
- **THEN** the extract yields zero batches with the declared schema

### Requirement: Every record carries exactly the declared columns

Each emitted row SHALL carry exactly the columns declared by its stream's
`StreamSpec`, projected by column label from the TSV header row after gzip
decompression, with values converted to the declared Arrow types (report
day parsed as `MM/DD/YYYY` into date32, decimal metrics as float64). A
payload that is not a parseable TSV — or a header that cannot be read —
SHALL raise before any batch is emitted.

#### Scenario: Declared columns are projected from the TSV header

- **WHEN** a report TSV contains the declared columns plus columns such as
  `Promo Code` and `Parent Identifier` that the stream does not declare
- **THEN** emitted batches carry only the declared columns with values
  converted to the declared types

#### Scenario: Malformed payload raises with zero batches

- **WHEN** a 200 response body is not a gzip/TSV report (for example a JSON
  error document)
- **THEN** extraction raises an actionable error and zero batches are emitted

### Requirement: Streams are fixed report configurations

The connector SHALL expose exactly two streams with module-level fixed
schemas: `sales` (reportType `SALES`, reportSubType `SUMMARY`, frequency
`DAILY`, version `1_0`) and `subscriptions` (reportType `SUBSCRIPTION`,
reportSubType `SUMMARY`, frequency `DAILY`, version `1_3`), each requesting
its own filter combination. An extract with a stream name that was not
declared SHALL raise an error listing the declared stream names.

#### Scenario: Each stream requests its own report configuration

- **WHEN** `subscriptions` is extracted
- **THEN** the request carries `filter[reportType]=SUBSCRIPTION`,
  `filter[reportSubType]=SUMMARY`, `filter[frequency]=DAILY`, and
  `filter[version]=1_3`

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Schema drift cannot widen or silently null-fill output

TSV columns not declared by the stream MUST NOT appear in the output: extra
header labels SHALL never widen the emitted schema. A declared column absent
from the report header SHALL raise an error naming the stream and the column
with zero batches emitted, as SHALL a row whose declared non-nullable value
is empty. The connector MUST NOT null-fill missing declared non-nullable
columns.

#### Scenario: Added report column leaves the stream unchanged

- **WHEN** Apple adds a column to the report that the stream does not declare
- **THEN** emitted batches carry only the declared columns

#### Scenario: Declared column missing from the header raises with zero batches

- **WHEN** a report's TSV header lacks a column the stream declares
- **THEN** extraction raises naming the stream and the column and zero
  batches are emitted

### Requirement: Emission order is deterministic

The connector SHALL emit rows ordered by ascending `report_date` first and
then by the remaining declared columns in declaration order (NULL sorting
before any non-NULL value), regardless of the order rows appear across
per-day report files, so an unchanged window always yields the same sequence
of records.

#### Scenario: Interleaved report days are reordered

- **WHEN** rows of different report days arrive in descending date order
- **THEN** emitted records are ordered by ascending `report_date`, then by
  the remaining declared columns

### Requirement: Authentication uses a per-extract JWT minted from the .p8 key

Extraction SHALL mint an ES256 JWT signed with the configured `.p8`
private key for each extract, carrying `iss` = the issuer ID, `kid` = the
key ID in the token header, `aud = appstoreconnect-v1`, and `exp` at most
20 minutes after `iat`, sent as `Authorization: Bearer <token>`. Using the
connector without its optional dependency SHALL raise an error naming
`balt-etl[app-store-connect]`.

#### Scenario: Token is minted per extract

- **WHEN** extraction runs with valid issuer ID, key ID, and private key
  path configured
- **THEN** every report request carries a freshly minted ES256 bearer token
  whose payload names the issuer ID and audience `appstoreconnect-v1`

#### Scenario: Missing configuration names the environment variable

- **WHEN** the connector is constructed without arguments and
  `BALT_APP_STORE_CONNECT_VENDOR_NUMBER` is unset
- **THEN** the raised error names `BALT_APP_STORE_CONNECT_VENDOR_NUMBER`

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `app-store-connect` extra
  installed
- **THEN** the raised error names `balt-etl[app-store-connect]`

### Requirement: Configuration comes from arguments or environment

The issuer ID, key ID, private key path, and vendor number SHALL come from
constructor arguments or the `BALT_APP_STORE_CONNECT_ISSUER_ID`,
`BALT_APP_STORE_CONNECT_KEY_ID`, `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`,
and `BALT_APP_STORE_CONNECT_VENDOR_NUMBER` environment variables;
constructor arguments SHALL override the environment.

#### Scenario: Constructor overrides environment

- **WHEN** a vendor number is passed to the constructor while
  `BALT_APP_STORE_CONNECT_VENDOR_NUMBER` is also set
- **THEN** the constructor value is used

#### Scenario: Environment supplies configuration

- **WHEN** the connector is constructed without arguments and all four
  variables are set
- **THEN** extraction authenticates and fetches reports using those values

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no report rows — including an empty window and a
window whose reports contain no rows — extraction SHALL complete
successfully and yield zero record batches whose schema equals
`StreamSpec.schema`.

#### Scenario: Empty window

- **WHEN** extracting a window that intersects no report rows
- **THEN** the extract completes without error and yields zero batches with
  the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

Repeated extraction of the same window against unchanged Apple reports SHALL
produce identical batches in the same order, because report dates are
derived from the window rather than from any fetch state and ordering is a
total order over the rows themselves.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against unchanged reports
- **THEN** both runs emit the same batches in the same order

### Requirement: API failures raise actionable errors before any batch

Non-404 HTTP failures during report download SHALL raise an error carrying
the status, endpoint, and a body snippet; a failure on any requested date
SHALL abort the whole extract with zero batches emitted (reports are
buffered before emission). Configuration errors SHALL name the environment
variable that supplied the offending value.

#### Scenario: Report endpoint rejects the request

- **WHEN** the endpoint answers 401 for a report request
- **THEN** extraction raises an error including the 401 status and endpoint,
  and zero batches are emitted

#### Scenario: Failure on a later date emits nothing

- **WHEN** the first report day parses but a later day's request fails
- **THEN** zero batches are emitted and the error names the failing date
