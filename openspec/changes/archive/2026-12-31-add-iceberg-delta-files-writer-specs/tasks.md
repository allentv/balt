# Tasks

## 1. Ground the deltas in the writers' source

- [x] 1.1 Re-read `src/balt/writers/iceberg.py` against `specs/writers/iceberg/spec.md` and adjust any wording that contradicts the code; verify every scenario maps to an actual code path (the `write_iceberg` mode branches, `_create_table` bootstrap, the empty-load early return, `load_iceberg_catalog`)
- [x] 1.2 Re-read `src/balt/writers/delta.py` against `specs/writers/delta/spec.md` the same way; verify scenarios map to the first-load branch, `_partition_predicate`/`_sql_literal`, the empty-load guards, and verbatim `storage_options` forwarding
- [x] 1.3 Re-read `src/balt/writers/files.py` and `to_table` in `src/balt/contracts.py` against `specs/writers/files/spec.md`; verify the schema-violation scenario matches `to_table`'s `ValueError` (raised before any output is opened) and the empty-output scenarios match the confirmed pyarrow behavior (zero-row Parquet with declared schema, header-only CSV, empty JSONL)

## 2. Consistency with the protocol and existing specs

- [x] 2.1 Verify shared rules are referenced by section (SPEC 4.3, 4.4, 5.1, 5.2) instead of restated, and that none of the three deltas duplicates a requirement owned by `writers/relational`, `writers/bigquery`, `writers/clickhouse`, or `writers/snowflake`; verify `openspec validate --changes` passes on the change
- [x] 2.2 Verify the proposal's "SPEC.md and pyproject not affected" claim by confirming SPEC.md §4.3, §4.4, §5.1–§5.4 already carry these writers' obligations and that this change's diff touches only `openspec/` files

## 3. Verification gates

- [x] 3.1 `ruff check src tests` exits 0
- [x] 3.2 `pyrefly check src tests` exits 0
- [x] 3.3 `pytest -m "not integration"` passes
- [x] 3.4 `openspec validate --specs --changes` reports 0 failures with no warnings

## Workflow follow-up

- Archive the change so the three deltas land as
  `openspec/specs/writers/{iceberg,delta,files}/spec.md`, each titled
  `# writers/<name> Specification` with its Purpose copied verbatim.
- Re-run `openspec validate --specs --changes` after archiving to confirm the
  synced main specs pass.
- Commit and push to `main` with a clean tree.