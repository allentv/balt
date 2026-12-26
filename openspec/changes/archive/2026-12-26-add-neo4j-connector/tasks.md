# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/neo4j/` with `__init__.py`
      re-exporting `Neo4jConnector`, `Neo4jStream`, plus
      `README.md`/`CHANGELOG.md` matching the redshift connector layout —
      verify the package imports (`python -c "from balt.connectors.neo4j
      import Neo4jConnector"`).

## 2. Connector implementation

- [x] 2.1 Implement `Neo4jStream` and `Neo4jConnector` in `connector.py`:
      lazy `neo4j` import naming `balt-etl[neo4j]`, `BALT_NEO4J_*`
      resolution with constructor override and `bolt://localhost:7687`
      default, backtick identifier quoting, validation-then-main queries per
      design.md, parameterized half-open window, deterministic `ORDER BY`,
      `to_native()` normalization, 10,000-row batches, error translation —
      verify with `pytest tests/test_neo4j_connector.py`.
- [x] 2.2 Write `tests/test_neo4j_connector.py` covering the five required
      cases (populated window, empty window, idempotent rerun, error
      handling, schema drift) plus configuration precedence, window
      parameters, `ORDER BY`, batching at `_BATCH_ROWS=2`, and temporal
      normalization, faking `neo4j.GraphDatabase.driver` — verify
      `pytest tests/test_neo4j_connector.py` passes.

## 3. Docs

- [x] 3.1 Expand `src/balt/connectors/neo4j/README.md` (install
      `pip install "balt-etl[neo4j]"`, configuration env vars, stream
      binding, usage snippet, datetime-typed `time_property` note) and
      record the change in the connector `CHANGELOG.md` — verify the
      README's usage snippet imports names that exist.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-neo4j-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/neo4j/spec.md` exists afterwards.
