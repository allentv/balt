# connectors/neo4j Delta Spec

## Purpose

Extract fixed-schema, window-bounded streams from Neo4j node labels so balt
pipelines can load graph data into Iceberg, Delta, or flat files under the
same projection, window, and failure obligations as the relational connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument, pass them to the source as query parameters, and select nodes in the
half-open interval `[start, end)` on the stream's declared time property.

#### Scenario: Half-open window filtering

- **WHEN** extracting with window `[10:00, 12:00)` against nodes timestamped 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 nodes are emitted

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the nodes inside that historical window

### Requirement: Configuration comes from arguments or environment

Connection settings SHALL come from constructor arguments or environment
variables (`BALT_NEO4J_URI`, `BALT_NEO4J_USER`, `BALT_NEO4J_PASSWORD`); the
connector MUST NOT hardcode credentials. Constructor values override the
environment, and a missing URI falls back to the default bolt endpoint. Each
configured stream maps to one node label and one time-typed property used
for the window predicate.

#### Scenario: Credentials provided via environment

- **WHEN** the connector is constructed without auth and `BALT_NEO4J_USER` and `BALT_NEO4J_PASSWORD` are set
- **THEN** extraction connects using those credentials

#### Scenario: Constructor overrides environment

- **WHEN** uri and auth are passed to the constructor while `BALT_NEO4J_URI`, `BALT_NEO4J_USER`, and `BALT_NEO4J_PASSWORD` are also set
- **THEN** the constructor values are used

#### Scenario: Missing credentials name the environment variables

- **WHEN** a user or password is neither passed to the constructor nor present in the environment
- **THEN** extraction raises an error naming the missing environment variable(s)

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no nodes, extraction SHALL complete successfully and
the result SHALL be a stream whose schema equals `StreamSpec.schema` with zero
record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no nodes
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Re-extraction of an unchanged window is deterministic

The connector SHALL emit nodes in a stable total order so that repeated
extraction of the same window against an unchanged source produces identical
batches.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against an unchanged graph
- **THEN** both runs emit the same batches in the same order

### Requirement: Driver and query failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[neo4j]`. Connection and query failures during extraction
SHALL raise an error that preserves the underlying driver error for
diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `neo4j` extra installed
- **THEN** the raised error names `balt-etl[neo4j]`

#### Scenario: Source unreachable

- **WHEN** extraction is attempted against a server that refuses connections
- **THEN** extraction raises an error that includes the original connection failure

### Requirement: Schema drift follows the projection rules

The query SHALL select exactly the properties declared by
`StreamSpec.schema` (never a wildcard projection). Source properties not
declared by the stream are never read; a declared property missing from any
node in the window SHALL raise an error identifying the stream, label, and
missing property before any record batch is emitted.

#### Scenario: Source gained property leaves the stream unchanged

- **WHEN** nodes in the window carry a property not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Declared property missing raises with zero batches

- **WHEN** a declared property is dropped or renamed on nodes in the window
- **THEN** extraction raises naming the stream, label, and missing property and zero batches are emitted
