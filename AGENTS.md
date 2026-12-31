# AGENTS.md

Instructions for coding agents working in balt (Bounded Arrow Loading Transport, Apache 2.0). Follow these rules whenever scaffolding, editing, or testing connectors, writers, or core contract code.

## Working on Changes with OpenSpec

This repository is governed by OpenSpec v2 (`openspec/` at the repo root,
project config in `openspec/config.yaml`, current behavior in
`openspec/specs/`):

- Before starting any work, check what is in flight:
  `openspec list --json` (read the JSON even when the command exits non-zero).
- Every behavior change — to `src/balt/contracts.py`, `src/balt/testing.py`,
  `src/balt/_cli.py`, the writers, or the obligations in SPEC.md — starts as an
  OpenSpec change: propose it (proposal + spec deltas + tasks), implement it
  from its tasks, then archive it so `openspec/specs/` reflects the code.
- The workflow skills ship in this repo under `.agents/skills/`
  (`openspec`, `openspec-explore`, `openspec-propose`,
  `openspec-apply-change`, `openspec-update-change`, `openspec-sync-specs`,
  `openspec-archive-change`). Use them instead of hand-editing files under
  `openspec/`.
- SPEC.md is the published BALT 0.2 protocol document. If a change alters the
  contract it describes, its tasks MUST include the matching SPEC.md edit.
- Docs-only or test-only changes that do not alter behavior do not need a
  change.

## Project Boundaries & Licensing

- Keep everything under Apache 2.0. Never add dependencies on source-available ingestion packages (such as dlt[hub] or dlthub-ai-harness) or introduce a separate ingestion control-plane server.
- Keep core dependencies in pyproject.toml limited to pyarrow>=17.0.0 and
  pydantic-settings>=2.6 (per-connector env-var settings classes; the HTTP
  transport stays standard-library only).
- Never import pyiceberg, deltalake, Airflow, duckdb, or cloud SDKs inside src/balt/__init__.py, src/balt/contracts.py, or src/balt/testing.py. Destination SDKs belong strictly inside src/balt/writers/ behind optional extras (iceberg, delta). Source-connector SDKs are allowed only per ADR 0003: inside that one connector's own package, declared as an optional extra, imported lazily inside a function, with missing-extra errors naming `balt-etl[<extra>]`.

## Schema Definition (recorded 2026-12-26)

- Declare stream schemas as module-level frozen `StreamSpec` constants in each
  connector's `schemas.py` (the postgres house pattern); `StreamSpec` itself is
  the dataclass (`src/balt/contracts.py`) that validates the schema at
  construction.
- Do NOT derive `pa.Schema` from Pydantic models or add a second schema source.
  Data-engineering best practice is declared schema-as-code validated at the
  boundary (data contracts: dbt model contracts, ODCS, Fowler's data-contracts
  pattern; Arrow cookbook: declare, never infer). Pydantic→Arrow needs a
  hand-rolled/bridge conversion (pydantic-to-pyarrow et al.) that covers column
  types only — not `partition_by`, `primary_key`, `write_mode`, or tz-precise
  Arrow types — and would drift against `batch.schema.equals(spec.schema)`.
- Pydantic's role in this repo is untrusted input: per-connector
  `BaseSettings` classes for environment configuration (pydantic-settings).
- Cross-cutting, long-lived decisions (dependency policy, schema philosophy,
  release process) are recorded as ADRs in `docs/adr/`; change-scoped
  rationale stays in the change's `design.md`.

## Implementing a New Connector

Connectors live in `src/balt/connectors/<name>/` — one folder per source,
with the package `__init__.py` exporting the connector's public names (never
a loose `.py` beside the folders); the contract gate test
(`tests/test_connector_contract_gate.py`) discovers every connector class
there automatically.

1. Satisfy the Connector Protocol structurally (name: str, streams() -> tuple[StreamSpec, ...], and extract(stream: str, window: ExtractWindow) -> ExtractResult). Do not add base-class inheritance or global plugin registries.
2. Declare explicit, fixed pa.Schema definitions in every StreamSpec:
   - Set tz="UTC" on every pa.TimestampType field.
   - Specify a non-empty primary_key whenever write_mode == "merge".
   - Default to write_mode="overwrite_partition" keyed on the window's partition column so Airflow retries and backfills stay idempotent without Iceberg equality deletes.
3. Return streaming Iterator[pa.RecordBatch] (or an ArrowStreamExportable exposing __arrow_c_stream__ for Rust/PyO3 extractors) matching spec.schema exactly (check_metadata=False), including on zero-row time windows.
4. Respect ExtractWindow strictly:
   - Treat window.start and window.end as timezone-aware UTC bounds (end > start).
   - Never read wall-clock datetime.now() inside extract() for window bounds; always derive extraction ranges from window.
5. Keep connectors destination-agnostic. Never reference Unity Catalog, AWS Glue, Lakekeeper, S3 buckets, or Airflow macros inside connector code.
6. Accept credentials and runtime overrides via constructor arguments or environment variables; never hardcode tokens or commit raw credentials into fixtures.

## Wrapping Third-Party Vendor CLIs

- Route subprocess calls through src/balt/_cli.py.
- Check binary existence at call time inside extract() using shutil.which(binary), raising FileNotFoundError with the binary name when missing. Never run binary checks at module import time.
- Write intermediate CLI dumps inside tempfile.TemporaryDirectory() so scratch files clean up automatically on both success and failure.
- Pass an explicit subprocess timeout and include captured stderr when raising on non-zero exit codes.
- When a CLI emits large JSONL, CSV, or Parquet dumps, parse in native code (pyarrow or dev/optional duckdb) and stream fixed-schema pa.RecordBatch objects rather than loading full files into Python dict lists.

## Writers (src/balt/writers/)

- Convert ExtractResult with as_batch_reader(spec, result) before writing.
- In iceberg.py, stream directly from pa.RecordBatchReader on unpartitioned tables and materialize pa.Table.from_batches(...) when writing partitioned tables or filtered overwrite(...) replacements. Stick to append and filtered partition overwrite (no Iceberg v2 equality deletes) so Unity Catalog, AWS Glue Iceberg REST, and Lakekeeper behave consistently.
- In delta.py, pass storage_options through to deltalake.write_deltalake(...) and support append, predicated partition overwrite, and merge on spec.primary_key.

## Required Tests & Verification

- Every new connector must include unit tests in tests/ (mocking subprocess.run or HTTP calls against sanitized fixtures) that call assert_connector_contract(connector, window) from balt.testing.
- Cover at least five cases per connector:
  1. Populated window matching spec.schema.
  2. Empty (zero-row) window yielding a valid zero-row stream with spec.schema.
  3. Idempotent rerun of the exact same ExtractWindow.
  4. Error handling (missing CLI binary and non-zero exit code / malformed payload).
  5. Schema drift: a source column added after the spec was declared leaves the
     stream unchanged; a declared column missing from the source raises with
     zero batches emitted (never NULL-filled).
- Mark Docker Compose tests (Postgres 17, an S3-compatible object store,
  Lakekeeper, Apache Polaris, MySQL 8.4, and ClickHouse) with
  @pytest.mark.integration so fast unit tests run standalone.
- Before finishing any change, run and report exact results for:

  ```bash
  ruff check src tests
  pyrefly check src tests
  pytest -m "not integration"
  ```

  `mise run check` runs all three.
