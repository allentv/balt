# spec-coverage Delta Specification

## Purpose

Binds the published contract to evidence: every numbered clause of SPEC.md
is either covered by a test named for it or explicitly exempted with a
reason, and the binding set is enforced in both directions so a SPEC edit
and a test edit can never silently drift apart. This is the enforceable
form of the 1.0 exit criterion ("frozen SPEC, every MUST tested").

## ADDED Requirements

### Requirement: Every SPEC clause is bound to a test or an explicit exemption

For every numbered clause of SPEC.md that contains a MUST or SHALL
obligation, at least one test whose name carries that clause's identifier
(e.g. `test_spec_4_3…` for clause 4.3) MUST exist. A clause with no such
test MUST instead appear in a exemptions entry that states the clause
identifier and the reason it cannot be established by a test (process or
policy clauses such as changelog discipline qualify; behavioral clauses do
not). The unit suite MUST fail, naming the clause, when either half is
missing.

#### Scenario: A newly added clause with no test fails the suite

- **WHEN** SPEC.md gains a numbered clause containing a MUST and no test
  name carries that clause's identifier and no exemption exists for it
- **THEN** the unit suite fails with an error naming the unbound clause

#### Scenario: A bound clause passes

- **WHEN** every MUST-bearing clause has at least one matching test name or
  a reasoned exemption entry
- **THEN** the unit suite passes

### Requirement: Bindings are live in both directions

A binding MUST NOT survive its test: if a test that carries a clause's
identifier is removed or renamed, the clause becomes unbound and the suite
MUST fail. Symmetrically, a test whose clause identifier no longer exists
in SPEC.md (clause deleted or renumbered) MUST fail the suite, so test
names never point at a contract that is gone.

#### Scenario: Deleting the test for a bound clause fails the suite

- **WHEN** the only test carrying clause 4.3's identifier is removed while
  4.3 remains in SPEC.md
- **THEN** the unit suite fails naming clause 4.3 as unbound

#### Scenario: Renumbering a clause without updating its test fails the suite

- **WHEN** a SPEC.md clause is renumbered but its test keeps the old identifier
- **THEN** the unit suite fails naming the test whose clause identifier no
  longer exists

### Requirement: Exemptions are explicit, reasoned, and current

Each exemption MUST name a clause identifier that exists in SPEC.md and a
human-readable reason. An exemption pointing at a clause that no longer
exists MUST fail the suite (the table may not accumulate dead entries), and
exemptions MAY cover only clauses whose obligation is process- or
policy-level, never a behavioral obligation that a test could establish.

#### Scenario: Dead exemption entry fails the suite

- **WHEN** SPEC.md's numbering changes so an exempted identifier no longer exists
- **THEN** the unit suite fails naming the stale exemption

#### Scenario: Behavioral clause cannot hide behind an exemption

- **WHEN** an exemption with a behavioral reason is declared for a clause
  that a test could establish (e.g. an error-when condition)
- **THEN** review rejects it: exemptions are reserved for process clauses,
  and the suite's clause-class check flags behavioral text in exemptions

### Requirement: The registry gates every unit run

The binding check MUST run in the default unit suite (the gate every pull
request runs) — not behind a marker, extra install, or integration
environment — so an unbound clause fails the same check gate that lint and
types do.

#### Scenario: Pull request with an unbound clause is red

- **WHEN** a pull request adds a MUST clause without a binding and CI runs
  the unit gate
- **THEN** the unit gate fails on the registry check
