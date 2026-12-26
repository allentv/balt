# connectors/elasticsearch Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams from Elasticsearch
index patterns so balt pipelines can load document data into Iceberg,
Delta, or flat files under the same projection, window, and failure
obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select documents whose `time_field` value falls in the half-open
interval `[start, end)`. The window SHALL narrow a server-side range query on
`time_field`; the exact half-open predicate SHALL be re-applied after
conversion per `time_encoding` (`epoch_seconds`, `epoch_millis`,
`iso8601`) to tz-aware UTC. Documents with missing or NULL time SHALL be
excluded. Wall-clock time MUST NOT set bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against documents timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 documents are emitted

#### Scenario: Boundary documents are decided by the exact filter

- **WHEN** a document's converted time equals the window start or the window end
- **THEN** the document at the start is emitted and the document at the end is not

#### Scenario: Missing time field is excluded

- **WHEN** an in-window query result has no `time_field` value or a NULL one
- **THEN** the document is skipped and no batch contains it

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the documents inside that historical window

### Requirement: Streams are caller-declared bindings

Each stream SHALL be a caller-declared binding of a `StreamSpec`, an index
pattern, a `time_field`, and a `time_encoding`; the connector MUST NOT
introspect index mappings to discover streams or columns. The `time_field`
SHALL be one of the declared columns, and `extract()` SHALL reject stream
names that were not declared by listing the declared ones.

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

#### Scenario: No mapping introspection

- **WHEN** the index gains or loses fields after the streams were declared
- **THEN** the declared stream bindings and their schemas are unchanged

### Requirement: Projection is limited to the declared schema

Document retrieval SHALL be restricted to the declared columns. Source
fields that are not declared MUST NOT appear in output or widen the schema.
A declared non-time column that is absent or NULL on any in-window document
SHALL raise an error identifying the stream and column before any batch is
emitted, instead of being NULL-filled.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** documents in the window carry fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared non-time column is absent or NULL on an in-window document
- **THEN** extraction raises naming the stream and column and zero batches are emitted

### Requirement: Pagination is deterministic and complete

Extraction SHALL page through matches using a point-in-time snapshot with
`search_after` over a sort on `time_field` ascending plus a unique
tiebreaker, so refreshes during extraction neither skip nor duplicate
documents. Emission order SHALL be a deterministic total order — converted
time first, document `_id` as tiebreaker — so re-extracting the same window
against an unchanged index yields identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged index
- **THEN** both runs emit the same batches in the same order

#### Scenario: Multi-page window emits each document exactly once

- **WHEN** the window spans more documents than one search page returns
- **THEN** every matching document is emitted exactly once in the deterministic order

### Requirement: Configuration comes from arguments or environment

The cluster URL SHALL come from a constructor `url` argument or the
`BALT_ELASTICSEARCH_URL` environment variable, defaulting to
`http://localhost:9200` when neither is provided. Optional authentication
SHALL come from `BALT_ELASTICSEARCH_API_KEY` or from
`BALT_ELASTICSEARCH_USERNAME` with `BALT_ELASTICSEARCH_PASSWORD`.
Configuration errors SHALL name the environment variable.

#### Scenario: URL provided via environment

- **WHEN** the connector is constructed without a url and `BALT_ELASTICSEARCH_URL` is set
- **THEN** extraction connects using that URL

#### Scenario: Constructor overrides environment

- **WHEN** a url is passed to the constructor while `BALT_ELASTICSEARCH_URL` is also set
- **THEN** the constructor url is used

#### Scenario: Optional API key authentication is used when configured

- **WHEN** `BALT_ELASTICSEARCH_API_KEY` is set
- **THEN** the client is constructed with that API key

#### Scenario: Invalid configuration names the environment variable

- **WHEN** the resolved configuration cannot be used to connect
- **THEN** the raised error names `BALT_ELASTICSEARCH_URL`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no documents, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero rows.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching documents
- **THEN** the extract completes without error and yields zero rows with the declared schema

### Requirement: Client and server failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[elasticsearch]`. Connection failures and server search
failures during extraction SHALL raise errors that preserve the underlying
failure as the cause. Because records are validated before emission, a
failure while paging raises with zero batches emitted.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `elasticsearch` extra installed
- **THEN** the raised error names `balt-etl[elasticsearch]`

#### Scenario: Cluster unreachable

- **WHEN** extraction is attempted against a URL that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

#### Scenario: Search failure while paging

- **WHEN** the server errors on a later search page
- **THEN** extraction raises an error that includes the original server error and emits zero batches
