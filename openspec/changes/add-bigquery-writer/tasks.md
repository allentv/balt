# Tasks

## 1. Contract (SPEC.md + version)

- [ ] 1.1 SPEC.md: add the §5 subsection for BigQuery writer obligations
      (next free §5 slot; §5.10 as of today — sibling writer changes are
      in flight, renumber if another lands first) covering the write-mode
      → job mapping, creation from the declared schema with the §4.4
      empty-load rules at job granularity, the new job-level atomicity
      definition (jobs ordered, failure leaves partitions unchanged or
      cleared, rerun converges per §4.1), and lazy client/ADC settings,
      then bump every `BALT 0.3` reference per §7.1 — verify
      `grep -n "BALT 0" SPEC.md` shows only the new version.
- [ ] 1.2 pyproject.toml: bump `project.version` `0.3.0` → `0.4.0` (no
      dependency edits — the `bigquery` extra already exists and is in
      `all`/dev) — verify `uv sync --all-extras` resolves and
      `python -c "import balt; print(balt.__version__)"` reports 0.4.0.

## 2. BigQuery writer

- [ ] 2.1 Implement `src/balt/writers/bigquery.py` (`write_bigquery`) per
      design.md: lazy `_client()` import behind the `bigquery` extra
      raising an error naming `balt-etl[bigquery]`, `create_table` from
      the declared Arrow→BigQuery type map with `TimePartitioning` from
      `spec.partition_by`, Arrow → Parquet tempfile →
      `load_table_from_file` job plans (append / partition-decorator
      truncate-load with delete+load fallback / predicated delete+load /
      whole-table truncate / staging load + `MERGE`), §4.4 empty-load job
      gating, job ordering with `.result()` waits, staging cleanup in
      `finally` — module docstring records the verified absence of
      `load_table_from_arrow` in the installed SDK; verify with
      `pytest tests/test_bigquery_writers.py`.
- [ ] 2.2 Write `tests/test_bigquery_writers.py` with a fake client
      (monkeypatch the `_client()` seam) covering: fresh-table creation
      (schema fields + partitioning), all mode job plans (write
      dispositions, destinations incl. `$YYYYMMDD` decorators, valid
      Parquet source bytes), DML text for delete and merge, §4.4
      empty-load branches, job-level atomicity ordering (delete completes
      before load starts), missing-argument error names the argument, and
      lazy import of `balt.writers` without the extra — verify
      `pytest tests/test_bigquery_writers.py` passes.
- [ ] 2.3 Update the `balt.writers` package docstring and the root README
      feature line for the new writer — verify
      `python -c "from balt.writers.bigquery import write_bigquery"`.

## 3. Verification gates

- [ ] 3.1 `ruff check src tests` passes.
- [ ] 3.2 `pyrefly check src tests` passes.
- [ ] 3.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-bigquery-writer`) after
  review, and verify `openspec/specs/writers/bigquery/spec.md` exists
  afterwards.
