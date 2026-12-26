# Tasks

## 1. Packaging and scaffolding

- [x] 1.1 Create `src/balt/connectors/__init__.py` as the connector landing
  zone; verify `uv run python -c "import balt.connectors"` succeeds.
- [x] 1.2 Add `postgres = ["psycopg[binary]>=3.1"]` to `pyproject.toml`
  optional-dependencies, include it in `all`, and add `psycopg[binary]` to the
  `dev` list; verify `uv sync --all-extras && uv run python -c "import psycopg; print(psycopg.__version__)"`.

## 2. Connector core extraction

- [x] 2.1 Implement `PostgresStream(spec, relation, time_column)` and
  `PostgresConnector(dsn, streams)` — explicit specs, DSN from constructor or
  `BALT_POSTGRES_DSN` with constructor precedence, unknown-stream error;
  verify with unit tests for the two configuration scenarios in
  `specs/connectors/postgres/spec.md`.
- [x] 2.2 Implement `extract()` with spec-driven quoted projection
  (`psycopg.sql.Identifier`, never `SELECT *`), parameterized `[start, end)`
  predicate derived solely from the window, and deterministic `ORDER BY`
  (primary-key columns when declared, else time column plus a tie-breaker);
  verify unit tests for half-open boundary rows, a historical window, an empty
  window yielding a valid zero-row stream through
  `assert_connector_contract`, and identical batches on rerun.
- [x] 2.3 Implement server-side cursor batching (`DECLARE ... NO SCROLL`,
  `fetchmany(10_000)`) building `pa.RecordBatch` with the explicit spec
  schema, connection/cursor closed in `finally`; verify a mocked cursor
  returning multiple fetch rounds produces batches each satisfying
  `batch.schema.equals(spec.schema, check_metadata=False)`.

## 3. Failure and drift semantics

- [x] 3.1 Implement error translation: lazy driver import whose failure names
  `balt[postgres]`, connection failures raised with the original driver error
  chained, and undefined-column errors wrapped to identify stream, column, and
  relation; verify three unit tests (missing extra, refused connection,
  dropped-column message contents).
- [x] 3.2 Pin every `stream-schema-projection` scenario as tests in
  `tests/test_postgres_connector.py`: source column added → emitted schema
  unchanged; declared subset of a wide source → only declared columns;
  dropped and renamed columns raise with zero batches emitted (no
  NULL-substitution); incompatible retyped values raise; compatible values
  emit declared types; verify the file passes under `mise run check`.

## 4. SPEC.md, version, and docs

- [x] 4.1 Add the projection obligations to SPEC.md as new §2 requirements
  (projection driven by the declared schema; declared-but-absent columns raise
  with no substitute values; output column types are the declared types) and
  bump the document designation to BALT 0.2 per §7.1; verify every requirement
  in `specs/stream-schema-projection/spec.md` has a matching numbered §2
  requirement.
- [x] 4.2 Bump `pyproject.toml` version 0.1.0 → 0.2.0 per SPEC 7.1; verify
  with `grep '^version' pyproject.toml` and a successful `uv sync`.
- [x] 4.3 Document the connector (config shape, drift behavior) in
  ARCHITECTURE.md and the `balt[postgres]` extra in README's Install section;
  verify every command in the new README lines runs as written.
- [x] 4.4 Extend the AGENTS.md per-connector test checklist from four cases to
  five by adding the schema-drift case (source gains a column → stream
  unchanged; declared column missing → raises with no batches); verify the
  checklist wording matches the `stream-schema-projection` scenarios.

## 5. Integration and gate

- [x] 5.1 Add an integration case to `tests/test_integration.py` extracting the
  seeded `balt_data.events` table with the real connector (reuse `WINDOW`,
  3 rows in range) and writing Parquet; verify `pytest -m integration` passes
  with the compose stack up.
- [x] 5.2 Run the full gate: `mise run check` green (ruff, pyrefly, unit
  tests) and `pytest tests/test_connector_contract_gate.py -v` shows
  `test_connector_passes_contract_gate[PostgresConnector]` passing instead of
  the no-connectors skip.

## Workflow follow-up

- Archive the change after review (`openspec archive`) so
  `openspec/specs/connectors/postgres/` and
  `openspec/specs/stream-schema-projection/` are created from the deltas.
