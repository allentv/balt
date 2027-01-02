# Design

## Context

SPEC.md numbers 37 clauses across §1–§7 (64 MUST/SHALL occurrences); the
test tree is flat under `tests/` plus `tests/contract_cases/`, ~3500 tests,
gated by ruff + pyrefly + `pytest -m "not integration"` on every PR. Nothing
today connects the two: no test references SPEC.md. The audit behind this
change found clauses 2.8, 4.3 and 7.2 with zero tests, partial evidence for
3.3, 4.4 and 5.5, and process-only clauses (7.1) that a unit test cannot
establish. The repo already has a working drift-guard idiom
(`EXPECTED_*` counters beside generators) — this change extends that idiom
from counts to relationships.

## Goals / Non-Goals

**Goals:**

- Make "every MUST tested" a mechanical property of the default suite, so
  1.0's freeze gate is a green build rather than a review argument.
- Bind clauses and tests bidirectionally: SPEC edits and test edits can
  each fail the gate alone.
- Close the audited gaps so the registry starts green, not aspirational.

**Non-Goals:**

- Editing SPEC.md's obligations (none change — see proposal).
- Binding §4.2 (contains no MUST) or unit-testing §7.1 (process) —
  handled structurally below, not by weakening the gate.
- Coverage percentages per line/branch; the unit is the clause, not the line.
- Binding `openspec/specs/**` requirements — those already live inside
  per-connector suites; this registry is SPEC.md-specific.

## Decisions

### D1: Bindings live in test *names*, discovered by a static scan

The registry regexes SPEC.md for clause identifiers (`^\d+\.\d+\s`) and
scans test sources for `def test_spec_<section>_<clause>_…`. Alternatives
considered: (a) a decorator/marker registering bindings at import time —
requires importing every test module from the checker, doubling collection
cost and failing on optional-dependency imports; (b) a hand-maintained
clause→test-name table — a second source of truth that rots exactly like
the absence it replaces. Names are already the single source: one grep
locates the evidence for any clause, and both drift directions fall out of
set comparison (unbound clause, stale identifier).

### D2: Testability is decided by the clause's own text

A clause block (its numbered line plus continuation lines until the next
clause or heading) enters the gate iff it contains `MUST` or `SHALL`.
§4.2 therefore leaves the gate by its own wording (MAY/SHOULD only) —
no special case needed — while §7.1 enters it and is handled by D3.

### D3: Exemptions are a keyed table with reserved reason prefixes

`EXEMPT: dict[clause_id, reason]` beside the registry, reason text required
to start with `process:` or `policy:` — the deterministic form of the
spec's "behavioral clauses cannot hide" scenario: a reason without a
reserved prefix fails, and review polices what follows the prefix. Dead
entries (identifiers absent from SPEC.md) fail as stale. Initial table:
`{"7.1": "process: changelog callouts are release-time review, not unit-testable"}`.
Same idiom as the repo's other guards: adding a clause or a test requires
no registry edit; only genuinely untestable clauses touch the table.

### D4: The three gap tests use each obligation's cheapest true surface

- **§2.8** — a representative HTTP connector with monkeypatched source rows
  carrying an unrepresentable value (e.g. text into `int64`): `extract`
  must raise and yield zero batches. Deterministic, offline, one connector
  (the generic enforcement is the shared from_pylist/schema contract, not
  per-vendor logic).
- **§4.3** — no offline Iceberg plan inspector exists, so the assertion
  lands where a real plan does: extend the live Iceberg integration
  suite to read snapshot summaries after merge/overwrite and assert the
  operation is copy-on-write with zero equality-delete content. Runs in the
  blocking integration job on every PR — the same tier where Iceberg
  writer behavior is already proven.
- **§7.2 / §5.5** — AST import scan of `src/balt/__init__.py`,
  `src/balt/contracts.py`, `src/balt/testing.py` (core) and every
  `connectors/*/` module (writer-SDK half of 5.5): top-level imports must
  resolve to `sys.stdlib_module_names` ∪ {`pyarrow`, `pydantic_settings`}
  for core, and connector imports must not name destination-SDK roots.
  AST, not source grep — it resolves `import a.b as c` and `from x import y`
  uniformly and cannot be fooled by comments.

### D5: §3.3 gets the same static treatment, scoped to `extract` bodies

Behavioral proof ("no wall-clock was read") cannot run offline for 89
connectors, so the guard walks each `extract()` method's AST for calls to
`now`/`today`/`time()`/`fromtimestamp`, with an allowlist dict (reason
prefixes as in D3) if a legitimate non-bound use appears. Scoped to
`extract` bodies: `now()` elsewhere (paging, auth expiry) is not a
violation of 3.3. Risk of false positives is accepted and bounded by the
allowlist; the risk of a silent wall-clock bound returning is the thing
this closes.

### D6: §4.4's explicit-predicate branch is a writer-suite case, not a
registry case

The existing empty-load tests cover the no-op branch; the missing branch
(predicate + empty load clears matches) is added to the suites of the
writers that accept a predicate (relational + files), asserted through
their normal read-back style.

## Risks / Trade-offs

- [Registry starts red because an audited gap resurfaces during
  implementation] → gap tests and registry land in the same change; the
  tasks order bindings after their tests, and a genuine code failure is
  fixed here (proposal — "the test is the obligation").
- [AST scans (D4/D5) are the only tests that read code structure] → they
  assert policy that behavior tests structurally cannot express (import
  bans, wall-clock bans); both are scoped to small, stable surfaces and
  fail with the offending file named.
- [§4.3 assertion only runs in the integration job] → accepted: Iceberg
  plans need a catalog; the unit-side alternative (mocking pyiceberg
  internals) would test the mock.
- [Clause renumbering in a future SPEC edit breaks many names at once] →
  intended: renumbering IS a contract change and should surface everywhere
  its evidence lives; the failure messages name every stale identifier.
- [Contributors learn the convention late] → the registry's failure text
  teaches it: unbound clause errors state the required naming pattern;
  CONTRIBUTING gets a short section.

## Migration Plan

Single change: registry lands green (tests first, then bindings, then the
gate), `docs/support.md` records the criterion, CONTRIBUTING documents the
pattern. No production code paths change unless a gap test exposes a real
defect. Rollback is a revert; nothing external consumes the naming
convention.

## Open Questions

None. Whether §7.1-style future process clauses accumulate is bounded by
D3's reserved prefixes and review; whether more exemptions are needed is
discovered at implementation, not guessed here.
