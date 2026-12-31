# Design

## Context

`openspec/specs/writers/` covers `relational`, `snowflake`, `bigquery`, and
`clickhouse`, but the three original destinations — `src/balt/writers/iceberg.py`,
`delta.py`, and `files.py` — have no capability spec. Their obligations
exist only as code and as prose in SPEC.md (§4.3 copy-on-write, §4.4
empty-load rules, §5.1 adapted conversion, §5.2 Iceberg, §5.3 Delta, §5.4
file writers). Behavior is already exercised by
`tests/test_integration.py` (file round-trip, Delta mode matrix, Iceberg
append/overwrite/merge contract on two catalogs). This change adds spec
files that describe the code as it behaves today; no code is touched.

## Goals / Non-Goals

**Goals:**

- Main specs for `writers/iceberg`, `writers/delta`, and `writers/files`
  that mirror existing, tested behavior and reuse the shared rules already
  in SPEC.md by reference (section numbers), matching the structure of the
  four existing writer specs.

**Non-Goals:**

- No code, test, or dependency changes; no new writer features.
- No SPEC.md edit and no pyproject version bump (proposal.md states why).
- No restructuring of the existing writer specs or SPEC.md writer sections.

## Decisions

1. **Three capabilities, one per writer module** (`writers/iceberg`,
   `writers/delta`, `writers/files`) instead of one combined
   "lakehouse-files" capability. Rationale: matches the established
   `openspec/specs/writers/<name>/` organization and the module boundary
   (`__init__.py` exposes each writer separately); alternative rejected
   because a combined capability would blur very different contracts
   (catalog semantics vs. storage options vs. file encodings).
2. **Spec the real import behavior, not the pattern used by newer
   writers.** `bigquery`/`snowflake`/`clickhouse` import their SDK lazily
   inside the write call and raise an error naming their extra;
   `iceberg.py`/`delta.py` import their SDK at submodule top level while
   the `balt.writers` initializer stays pyarrow-only. The deltas therefore
   require only that `import balt.writers` never pulls the SDK — writing a
   stricter "lazy inside the write call" requirement would contradict the
   code. Alternative (changing the code to match the newer pattern) is
   explicitly out of scope: this change is documentation of behavior.
3. **Reference SPEC.md shared rules by section** (`4.4`, `5.1`, `5.2`,
   `4.3`) instead of restating them, mirroring how the relational and
   BigQuery specs cite section 4.4. Keeps a single source of truth for
   cross-writer rules.
4. **Document write-mode independence of the file writers** as its own
   requirement. The writers ignore `StreamSpec.write_mode` and rewrite the
   target per call; without stating it, a reader would reasonably assume
   `merge` reaches files too.
5. **Ground edge-case scenarios in verified semantics.** Empty-load file
   outputs (zero-row Parquet with declared schema, header-only CSV, empty
   JSONL) and ISO-8601 CSV timestamps were confirmed against the installed
   pyarrow rather than assumed.

## Risks / Trade-offs

- [Spec drifts from code as the writers evolve] → The three requirements
  are tied to observable behavior (modes, empty loads, encodings) and are
  re-checked against source in tasks group 2; future writer changes go
  through their own OpenSpec changes.
- [`openspec validate --strict` warns on long requirement descriptions or
  weak scenarios] → Descriptions are kept under the 500-character limit
  and every scenario carries a WHEN/THEN pair; `openspec validate
  --specs --changes` runs before archive.
- [A scenario over-promises what tests prove] → Scenarios cite behavior
  either asserted in `tests/test_integration.py` or directly implied by
  the conversion helpers; tasks group 3 runs the existing gates unchanged.

## Migration Plan

None: spec-only change. Archive copies the three deltas into
`openspec/specs/writers/`; rollback is reverting those three files.

## Open Questions

None.