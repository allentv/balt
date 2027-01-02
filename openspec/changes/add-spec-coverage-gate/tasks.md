# Tasks

## 1. Gap and partial-guard tests (named for their clauses from the start)

- [ ] 1.1 `test_spec_2_8_unrepresentable_value_raises` — drive a
      representative HTTP connector's `extract` with monkeypatched source
      rows carrying a value that cannot be represented in the declared
      Arrow type (text into `int64`); assert a raise and zero batches
      emitted. If current code violates §2.8, fix the enforcement in this
      change. Verify: the new test passes and the owning connector's
      existing suite still passes.
- [ ] 1.2 `test_spec_4_3_iceberg_writer_never_emits_equality_deletes` —
      extend the live Iceberg integration suite: after merge and
      partition-overwrite loads, read the table's snapshot summaries and
      assert copy-on-write operations with zero equality-delete content.
      Verify: `pytest tests/test_integration.py -k iceberg` passes with
      `integration.compose.yaml` up (the local integration stack).
- [ ] 1.3 `test_spec_7_2_core_imports_are_pyarrow_only` +
      `test_spec_5_5_no_destination_sdks_outside_writers` — one AST import
      scan: core modules (`balt/__init__.py`, `balt.contracts`,
      `balt.testing`) may import only stdlib ∪ {pyarrow, pydantic_settings};
      connector modules may not import destination-SDK roots. Verify: both
      tests pass today, and a temporary forbidden-import mutation in each
      scope makes them fail (mutation confirmed, then reverted).
- [ ] 1.4 `test_spec_3_3_extract_bodies_never_read_wall_clock` — AST walk
      of every connector's `extract()` body for `now`/`today`/`time()`/
      `fromtimestamp` calls, with a reason-prefixed allowlist dict beside
      it. Verify: the scan passes across all 89 connectors, and a temporary
      `datetime.now()` insertion into one extract body fails it (then
      reverted).
- [ ] 1.5 `test_spec_4_4_predicate_empty_load_clears_matches` — add the
      explicit-predicate-with-empty-load branch to the relational and files
      writer suites (predicate matches rows → they are cleared; unrelated
      rows untouched). Verify: the touched writer test files pass
      standalone.

## 2. Coverage registry

- [ ] 2.1 Build `tests/test_spec_coverage.py`: parse SPEC.md clause
      identifiers and their blocks, gate clauses containing MUST/SHALL,
      scan test sources for `test_spec_<section>_<clause>_` names, and
      compare both sets against the `EXEMPT` table (initial entry: 7.1
      with a `process:` reason). Failure messages name the clause and state
      the required naming pattern. Verify: registry self-tests pass using
      temp fixtures for every scenario in the spec — unbound clause fails,
      deleted binding fails, stale test identifier fails, dead exemption
      fails, non-reserved reason prefix fails, all-bound passes.
- [ ] 2.2 Bring the real tree to green: ensure every gated clause from §1–§7
      is bound by this change's tests (group 1) or exempted, with no dead
      entries. Verify: `pytest tests/test_spec_coverage.py -q` passes and
      `pytest -m "not integration"` stays green overall.

## 3. Documentation

- [ ] 3.1 Add a CONTRIBUTING.md section documenting the clause-binding
      convention, the exemptions table, and why both exist (1.0 exit
      criterion). Verify: the section renders and its example name matches
      the registry pattern.
- [ ] 3.2 Add the 1.0 exit criterion to `docs/support.md` under
      Versioning — "1.0 = SPEC.md frozen and the spec-coverage registry
      green" — and confirm the pre-1.0/latest-line-only security wording
      carries to 1.x unchanged. Verify: the docs site builds with the
      dead-link check on.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes (whole unit suite including
      every test added above).
