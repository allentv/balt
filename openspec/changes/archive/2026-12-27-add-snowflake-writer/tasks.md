# Tasks

## 1. Contract (SPEC.md + version)

- [x] 1.1 SPEC.md: add the §5 subsection for Snowflake writer obligations
      (next free §5 slot; §5.9 as of today — sibling writer changes are in
      flight, renumber if another lands first) covering write-mode mapping,
      creation from the declared schema with the §4.4 empty-load rules,
      transactional atomicity, and lazy driver/argument-only settings, then
      bump every `BALT 0.3` reference per §7.1 — verify
      `grep -n "BALT 0" SPEC.md` shows only the new version.
- [x] 1.2 pyproject.toml: bump `project.version` `0.3.0` → `0.4.0` (no
      dependency edits — the `snowflake` extra already exists and is in
      `all`/dev) — verify `uv sync --all-extras` resolves and
      `python -c "import balt; print(balt.__version__)"` reports 0.4.0.

## 2. Snowflake writer

- [x] 2.1 Implement `src/balt/writers/snowflake.py` (`write_snowflake`)
      per design.md: lazy `_driver()` import behind the `snowflake` extra
      raising an error naming `balt-etl[snowflake]`, `CREATE TABLE IF NOT
      EXISTS` from the declared Arrow→Snowflake type map, paged multi-row
      INSERT append, single-transaction delete+insert for
      `overwrite_partition` (predicate / partition-tuple / whole-table
      branches), native `MERGE INTO` for `merge`, §4.4 empty-load branches,
      commit/rollback/close in `finally`, identifier validation and
      quoting — module docstring records the type map, transaction posture,
      and the rejected `write_pandas` constraint; verify with
      `pytest tests/test_snowflake_writers.py`.
- [x] 2.2 Write `tests/test_snowflake_writers.py` with a fake connection
      (monkeypatch the `_driver()` seam) covering: fresh-table creation
      from the declared schema, all four mode SQL shapes, §4.4 empty-load
      branches, atomicity (rollback called, commit not called on failure),
      missing-argument error names the argument, and lazy import of
      `balt.writers` without the extra — verify
      `pytest tests/test_snowflake_writers.py` passes.
- [x] 2.3 Update the `balt.writers` package docstring and the root README
      feature line for the new writer — verify
      `python -c "from balt.writers.snowflake import write_snowflake"`.

## 3. Verification gates

- [x] 3.1 `ruff check src tests` passes.
- [x] 3.2 `pyrefly check src tests` passes.
- [x] 3.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-snowflake-writer`) after
  review, and verify `openspec/specs/writers/snowflake/spec.md` exists
  afterwards.
