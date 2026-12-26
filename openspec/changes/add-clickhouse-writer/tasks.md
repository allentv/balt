# Tasks

## 1. Contract (SPEC.md + version)

- [ ] 1.1 SPEC.md: add the §5 subsection for ClickHouse writer obligations
      (next free §5 slot; §5.11 as of today — sibling writer changes are
      in flight, renumber if another lands first) covering the write-mode
      mapping, eventual merge semantics via ReplacingMergeTree (converged
      rows, `FINAL` for immediate dedup), creation from the declared
      schema with the §4.4 empty-load rules at statement granularity,
      statement-level atomicity (synchronous deletes before inserts,
      non-transactional delete+insert, rerun converges per §4.1), and lazy
      driver/argument-only settings, then bump every `BALT 0.3` reference
      per §7.1 — verify `grep -n "BALT 0" SPEC.md` shows only the new
      version.
- [ ] 1.2 pyproject.toml: bump `project.version` `0.3.0` → `0.4.0` (no
      dependency edits — the `clickhouse` extra already exists and is in
      `all`/dev) — verify `uv sync --all-extras` resolves and
      `python -c "import balt; print(balt.__version__)"` reports 0.4.0.

## 2. ClickHouse writer

- [ ] 2.1 Implement `src/balt/writers/clickhouse.py` (`write_clickhouse`)
      per design.md: lazy `_client()` import behind the `clickhouse`
      extra raising an error naming `balt-etl[clickhouse]`, DSN validation
      matching the connector's rule, `CREATE TABLE IF NOT EXISTS` from the
      declared Arrow→ClickHouse type map with `ENGINE` ReplacingMergeTree
      iff `write_mode == "merge"`, `ORDER BY` primary key or `tuple()`,
      `PARTITION BY` first partition column, streaming `insert_arrow` for
      unpartitioned append, synchronous mutation delete (`mutations_sync:
      1`) / `DROP PARTITION` / `TRUNCATE` branches, type-aware partition
      literal rendering, §4.4 empty-load branches — module docstring
      records the eventual-merge and `FINAL`-read requirements; verify with
      `pytest tests/test_clickhouse_writers.py`.
- [ ] 2.2 Write `tests/test_clickhouse_writers.py` with a fake client
      (monkeypatch the `_client()` seam) covering: fresh-table creation
      (type map, engine iff merge, order key, partition clause), all mode
      operation shapes (mutation SQL + settings, per-partition drops with
      rendered literals, truncate, merge insert), §4.4 empty-load branches,
      synchronous-delete-before-insert ordering, missing-argument error
      names the argument, and lazy import of `balt.writers` without the
      extra — verify `pytest tests/test_clickhouse_writers.py` passes.
- [ ] 2.3 Update the `balt.writers` package docstring and the root README
      feature line for the new writer — verify
      `python -c "from balt.writers.clickhouse import write_clickhouse"`.

## 3. Verification gates

- [ ] 3.1 `ruff check src tests` passes.
- [ ] 3.2 `pyrefly check src tests` passes.
- [ ] 3.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-clickhouse-writer`) after
  review, and verify `openspec/specs/writers/clickhouse/spec.md` exists
  afterwards.
