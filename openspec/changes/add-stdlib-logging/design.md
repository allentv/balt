# Design

## Context

No module under `src/balt/` uses `logging` today (proposal.md — Why). The
library has three shared seams and 89 unshared extractors:

- `src/balt/__init__.py` — the only place that can set a package-wide
  logging convention.
- `src/balt/writers/` — every load's write path converges here, so rows,
  target, mode and duration are all observable without touching connectors.
- `src/balt/_cli.py` — the shared vendor-CLI wrapper (`run_cli`).
- `connectors/*/connector.py` — 89 independent `extract()` implementations
  with **no** shared base class or HTTP helper (structural protocol per
  ADR 0003), so window logging at the source has no central hook.

Constraints: stdlib `logging` only (pyproject dependency policy), no
behavior change for users who never configure logging, and log records may
never carry secrets (proposal.md — Secret hygiene).

## Goals / Non-Goals

**Goals:**

- One consistent, greppable record vocabulary across all writers and
  connectors (field names identical everywhere).
- Zero cost beyond lazy %-formatting when the host has not configured
  logging; zero records when it has not.
- A mechanically checkable no-secrets guarantee (test, not just review).

**Non-Goals:**

- Structured/JSON logging — hosts choose formatters; balt emits
  `%`-style lazy messages.
- Metrics, tracing, OpenTelemetry.
- Row counts on the extract side: every consumer of an `ExtractResult`
  passes through a writer, which owns the row/duration record.
- Instrumenting `balt.testing` (test-side) or logging errors that are
  raised — the exception remains the error channel; balt does not log an
  exception it raises (the host logs it at its boundary, avoiding
  double-reporting).

## Decisions

### D1: `NullHandler` on the package logger in `balt/__init__.py`

Python's `logging.lastResort` handler would otherwise print WARNING+ from
an unconfigured host to stderr — violating "silent unless configured". A
`NullHandler` on the `balt` logger marks records as handled (suppressing
`lastResort`) while still propagating to root, so any host configuration
(`basicConfig`, dictConfig, framework logging) receives them unchanged.
Alternative considered: document "call basicConfig yourself" — rejected,
it makes the library noisy for embedders who never asked.

### D2: A shared helper module for load records (`src/balt/_log.py`)

Writers would drift if each hand-rolled its record string. One helper —
`log_load_completed(logger, relation, mode, rows, batches, seconds)` —
freezes the field vocabulary (`relation=`, `mode=`, `rows=`, `batches=`,
`seconds=`) across all writers, and gives review one choke-point for the
secret rule. Alternative: structured `logger.info("load", extra={...})` —
rejected: `extra` fields disappear under many default formatters, hurting
grep-ability; plain messages keep records self-describing.

### D3: Extract entry logging is one identical line per connector, applied by codemod

Each `extract()` gets the same two statements immediately after its
docstring: an `INFO` record with `stream=` and `window=` bounds. The 89
insertions are mechanical (ast-grep based codemod), then verified by the
existing full gate (`ruff`, `pyrefly`, 3400+ tests, contract gate) plus a
new test that walks the connector registry and asserts the log line's
presence — so a future connector cannot be scaffolded without it.
Alternative: wrapping generators to also log extract completion/row
counts — rejected for this change: completion logging requires re-wrapping
every return path (generator vs. materialized), roughly doubling the
per-connector risk for a second field the writer already records.

### D4: Timing with `time.perf_counter()` at the seam that already iterates

Writers count rows in the same loop that already consumes batches — no
re-read, no buffering, no second pass (the streaming/`RecordBatchReader`
contract is untouched). `_cli.py` times `subprocess.run` directly.
Alternative: a decorator on writer functions — rejected: writers take
generator arguments and raise mid-flight; a decorator obscures which phase
the duration covers and complicates every signature.

### D5: Secret hygiene is enforced by construction and by test

Log calls may only interpolate scalar, non-credential fields (host,
database, schema, relation, stream, window, counts, durations) — never the
settings object, connection kwargs, or URIs. The spec's scenario becomes a
deterministic unit test: run a writer load and a connector extract with a
known sentinel password under a `DEBUG` capturing handler, assert the
sentinel (and any token) appears in no formatted record. This catches
future regressions mechanically rather than relying on review vigilance.

## Risks / Trade-offs

- [Codemod inserts a line into 89 files with subtle body variations
  (docstrings, early returns)] → insert position is AST-derived (after
  docstring, before first statement); the full gate plus a registry test
  failing on any missed connector bounds the blast radius.
- [An interpolated value could leak a secret in a future edit] → D5's
  sentinel test runs in the default suite on every change; helper-based
  emission (D2) concentrates most call sites in one reviewable file.
- [Users who already configured root logging suddenly see balt records] →
  additive and intended; levels stay INFO/DEBUG, one record per load and
  per extract, never per row.
- [INFO volume in tight loops] → the spec pins records to load/extract
  boundaries; per-batch detail is DEBUG-only and pytest remains quiet
  because no test configures `balt` loggers above the NullHandler.
- [`perf_counter` durations differ across platforms] → records carry
  non-negative elapsed seconds; no test asserts precision beyond that.

## Migration Plan

Pure addition behind the NullHandler: no user-visible output changes
without host configuration. Ships with the next tagged release (proposal —
Impact); rollback is a plain revert since no caller signature changes.

## Open Questions

None. The remaining judgment call — whether raised errors should also be
logged — is resolved in Non-Goals (they should not; the exception is the
channel), so specs, approach, and tasks are stable.
