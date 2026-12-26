# Neo4j connector

Extracts fixed-schema, window-bounded streams from Neo4j node labels into
Arrow record batches, so balt pipelines can load graph node data into
Iceberg, Delta, or flat files.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[neo4j]"
```

## Configuration

- Constructor: `Neo4jConnector(uri=..., auth=(user, password), streams=(...))`
- Environment:
  - `BALT_NEO4J_URI` — the bolt/scheme URI, used when the constructor omits
    `uri`; defaults to `bolt://localhost:7687` when neither the constructor
    nor the environment sets one.
  - `BALT_NEO4J_USER` and `BALT_NEO4J_PASSWORD` — credentials, used when the
    constructor omits `auth`; constructor values override the environment.

Credentials are never hardcoded: a missing user or password raises a
`ValueError` naming the missing environment variable(s).

## Streams

Streams are declared by the caller, never introspected: each
`Neo4jStream(spec, label, time_property)` binds one fixed `StreamSpec` to one
node label and one window property. The query returns exactly the columns in
`spec.schema` (never a wildcard projection) and filters `time_property` with
the half-open window `[start, end)` in a deterministic order. A declared
column missing from any node in the window raises before any batch is
emitted; source properties that are not declared are never read.

`time_property` must be a datetime-typed property: it is compared against
the window's timezone-aware UTC datetimes, so the stored property type must
match the window parameter type.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.neo4j import Neo4jConnector, Neo4jStream

connector = Neo4jConnector(
    streams=(
        Neo4jStream(spec=spec, label="Event", time_property="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, Cypher query
  composition, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/neo4j/spec.md`;
unit tests live in `tests/test_neo4j_connector.py`.
