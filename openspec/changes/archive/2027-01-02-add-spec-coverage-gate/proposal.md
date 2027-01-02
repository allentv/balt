# Proposal

## Why

The 1.0 decision (explore session, 2027-01-02) is: **1.0 = SPEC.md contract
freeze for production adopters, gated on "every MUST tested"**. Today
nothing binds SPEC.md's 37 numbered clauses (64 MUST/SHALL) to any test —
there is no coverage mapping at all — and an audit of the tree found three
testable MUSTs with zero tests (§2.8 unrepresentable values, §4.3 Iceberg
equality deletes, §7.2 core import policy), three partially guarded clauses
(§3.3, §4.4 predicate branch, §5.5), and no mechanism that would notice the
next gap. A freeze without a binding gate would be a claim, not evidence.

## What Changes

- **Clause-naming convention**: a test that establishes a SPEC clause's
  behavior is named `test_spec_<section>_<clause>…`
  (e.g. `test_spec_4_3_iceberg_writer_never_emits_equality_deletes`), so
  bindings are greppable in both directions.
- **Coverage registry**: `tests/test_spec_coverage.py` parses SPEC.md's
  numbered clauses and requires every clause to be either bound to at least
  one named test or listed in an explicit exemptions table with a reason
  (for process clauses like §7.1). A new or renumbered clause with no
  binding, a bound test that disappears, or an exemption without a matching
  clause fails the suite — drift is caught in both directions.
- **Three missing MUST tests**: §2.8 (source value unrepresentable in the
  declared Arrow type → raise, zero batches), §4.3 (Iceberg writer never
  writes v2 equality deletes — asserted against the writer's emitted plan),
  §7.2/§5.5 (core modules import no destination SDK — static import scan).
- **Three partial-guard tests**: §3.3 (extraction bounds derive only from
  the window, never wall-clock), §4.4 (explicit predicate + empty load
  clears exactly the matching rows), §5.5 tightened (connector modules
  import no writer SDK).
- **Support policy**: `docs/support.md` records the 1.0 exit criterion —
  SPEC freeze plus a green registry — and SECURITY.md's latest-line-only
  rule extends unchanged to 1.x (already the stated behavior; no code
  change).
- If a gap test fails against current code, the fix lands in this change —
  the test is the obligation, the code must meet it.

## Capabilities

### New Capabilities

- `spec-coverage`: every SPEC.md clause is bound to a named test or an
  explicit, reasoned exemption, and the binding set is enforced
  bidirectionally by the suite.

### Modified Capabilities

_None._ The `release` capability already requires the check gate to pass
before any publish (including a future `v1.0.0` tag), so a registry that
runs in the gate enforces the 1.0 criterion without a new release
requirement; the human-readable criterion lives in `docs/support.md`
(policy prose, not contract behavior).

## Impact

- **SPEC.md**: not affected — obligations are unchanged; this change binds
  tests to them rather than editing them (the three gap tests assert text
  that already stands).
- **pyproject.toml version**: not affected — test-only plus policy docs;
  the version moves with its next tagged release as usual.
- **Code**: new `tests/test_spec_coverage.py`; new/extended tests in the
  connector, iceberg-writer, and dependency-policy areas; SPEC.md-derived
  exemptions table beside the registry; `docs/support.md` §Versioning.
- **Dependencies**: none.
- **Compatibility**: non-production-facing — the suite grows; a red build
  on the next unbound clause is the intended behavior, not a break.
