# connectors/chromadb Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams (documents and
metadata) from a Chroma server's collections so balt pipelines can load
vector-database content into Iceberg, Delta, or flat files under the same
projection, window, and failure obligations as the other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose `time_field` value falls in the half-open
interval `[start, end)`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against records timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 records are emitted

#### Scenario: Boundary records are decided by the encoding conversion

- **WHEN** a record's converted time equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Time field values convert per the stream's encoding

The bound comparison SHALL convert each record's `time_field` value
according to the stream's declared `time_encoding` (`epoch_seconds`,
`epoch_millis`, or `iso8601`), normalized to tz-aware UTC. A record whose
time value is missing or NULL SHALL be excluded from every window, exactly
as a NULL time column would be excluded by a SQL range predicate.

#### Scenario: Each time encoding converts to the same window

- **WHEN** three streams declare the same instants as `epoch_seconds`, `epoch_millis`, and `iso8601`
- **THEN** each stream selects exactly the records inside the window

#### Scenario: Record lacking the time field is excluded

- **WHEN** a record's metadata has no `time_field` key or a NULL value for it
- **THEN** the record is skipped and no batch contains it

#### Scenario: Unparseable time value raises naming the record

- **WHEN** a record's `time_field` value cannot be converted under the declared `time_encoding`
- **THEN** extraction raises naming the stream, collection, and record id and emits zero batches

### Requirement: Collection selection is caller-declared

Each stream SHALL declare an optional `collection_pattern` matched
case-sensitively against collection names (a glob pattern; when omitted,
every collection matches). The connector MUST NOT infer streams from
collections: collections that do not match any stream's pattern SHALL
never be read, and matching collections SHALL be merged into their stream
in deterministic collection-name order.

#### Scenario: Pattern selects its collections

- **WHEN** a stream declares `collection_pattern="docs_*"` and the server holds `docs_a`, `docs_b`, and `users`
- **THEN** only `docs_a` and `docs_b` are read

#### Scenario: Omitted pattern reads every collection

- **WHEN** a stream declares no `collection_pattern`
- **THEN** all collections on the configured tenant/database are read for that stream

#### Scenario: Unmatched collections are never read

- **WHEN** a stream's pattern matches no collection
- **THEN** extraction yields a valid zero-row stream without reading any collection's records

### Requirement: Projection is driven by the declared schema

Each stream SHALL be a caller-declared binding (`collection_pattern`,
`time_field`, `time_encoding` plus the `StreamSpec`); the connector MUST
NOT introspect collections to discover streams or columns. Only declared
columns SHALL be emitted; undeclared source fields MUST NOT appear.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** records in the window carry metadata keys not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name that was not declared
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Declared columns resolve from record context

Declared columns SHALL resolve as: `collection` → the matched collection
name, `id` → the record id, `document` → the record document, anything
else → the metadata key of that name; these three reserved names shadow
metadata keys of the same name.

#### Scenario: Reserved columns resolve from record context

- **WHEN** a schema declares `collection`, `id`, and `document` columns
- **THEN** each emitted row carries the collection name, record id, and record document

### Requirement: Declared columns must be present on in-window records

A declared column missing (or NULL) on any in-window record SHALL raise an
error identifying the stream and the missing column before any batch is
emitted; NULL-filled batches MUST NOT be emitted as a fallback.

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column is absent from an in-window record's metadata
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

### Requirement: Embedding vectors are never emitted

The connector SHALL read only record ids, documents, and metadata
(`include=["documents", "metadatas"]`) and MUST NOT request, materialize,
or emit embedding vectors, images, or URIs; the output schema is limited
to the caller's declared columns.

#### Scenario: Embeddings are excluded from reads

- **WHEN** records are read from a collection
- **THEN** the read request's `include` lists only `documents` and `metadatas`

#### Scenario: Output never contains vector data

- **WHEN** a source record carries a high-dimensional embedding
- **THEN** emitted batches contain only the declared columns

### Requirement: Access to the source is read-only

The connector SHALL only list and read collections and records and MUST
NOT create, modify, upsert, delete, or reset any collection or record on
the source server.

#### Scenario: No write operations are issued

- **WHEN** extraction runs against a server
- **THEN** only collection listing and record reading methods are called

### Requirement: Configuration comes from arguments or environment

Connection settings SHALL come from constructor arguments or the
`BALT_CHROMADB_HOST`, `BALT_CHROMADB_PORT`, `BALT_CHROMADB_SSL`,
`BALT_CHROMADB_TOKEN`, `BALT_CHROMADB_TENANT`, and `BALT_CHROMADB_DATABASE`
environment variables, defaulting to `localhost`, `8000`, `false`, unset,
and the server's default tenant/database when neither is provided.
Constructor arguments SHALL take precedence over the environment.
Configuration errors SHALL name the offending environment variable.

#### Scenario: Connection settings provided via environment

- **WHEN** the connector is constructed without overrides and `BALT_CHROMADB_HOST` / `BALT_CHROMADB_PORT` are set
- **THEN** extraction connects to that host and port

#### Scenario: Constructor overrides environment

- **WHEN** a host is passed to the constructor while `BALT_CHROMADB_HOST` is also set
- **THEN** the constructor host is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** the resolved configuration cannot be used (for example a non-numeric `BALT_CHROMADB_PORT`)
- **THEN** the raised error names `BALT_CHROMADB_PORT`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema`
with zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL page collections and records completely, sort the
window's records lexicographically by collection name and then record id,
and emit batches in that order, so repeated extraction of the same window
against an unchanged source produces identical batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged server
- **THEN** both runs emit the same batches in the same order

#### Scenario: Paged reads are reassembled deterministically

- **WHEN** a collection's records span several limit/offset pages
- **THEN** the emitted order is by (collection name, id) regardless of page arrival order

### Requirement: Client and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[chromadb]`. Connection failures when contacting the
server SHALL raise before any batch is emitted, and client failures during
reading SHALL raise errors that preserve the underlying failure for
diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `chromadb` extra installed
- **THEN** the raised error names `balt-etl[chromadb]`

#### Scenario: Server unreachable

- **WHEN** extraction is attempted against a server that refuses connections
- **THEN** extraction raises an error that includes the original connection failure and emits zero batches

#### Scenario: Client failure mid-extract

- **WHEN** the client raises while reading records
- **THEN** extraction raises an error that includes the original client error and emits zero batches
