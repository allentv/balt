# Proposal

## Why

balt is completely silent at runtime: no module under `src/balt/` emits a
single log record, so production operators cannot see which window a load
covered, how many rows moved, or how long a write took without attaching a
debugger. The production-readiness scoping session (2027-01-02) chose
adding stdlib logging over declaring "instrumentation is the orchestrator's
layer", because the library — not the DAG — is the component that knows
targets, row counts, write modes, and durations.

## What Changes

- **Package logging convention**: the `balt` package attaches one
  `logging.NullHandler` to its logger, so importing balt configures nothing
  and stays silent unless the embedding application configures logging for
  the `balt` hierarchy (standard library practice for distributable
  libraries).
- **Writer load lifecycle**: every writer module under `src/balt/writers/`
  emits one `INFO` record per completed load — target relation, write mode,
  row count, batch count, elapsed seconds — and per-batch progress at
  `DEBUG`.
- **Connector extract entry**: every connector's `extract()` emits one
  `INFO` record on entry with the stream name and the window bounds
  (`window.start`, `window.end`, both timezone-aware UTC), so each load's
  chronology starts with the window it covered.
- **CLI seam** (`src/balt/_cli.py`): `DEBUG` record naming the vendor
  binary and its duration. Failures keep raising exactly as today — the
  exception remains the error channel; the log line adds context only.
- **Secret hygiene**: log records MUST NOT contain passwords, tokens,
  keys, or credential-bearing URIs; hosts, databases, schemas, tables and
  window bounds only. No new dependencies — stdlib `logging` only.
- **Docs**: document the `balt.*` logger hierarchy, the level policy, and a
  minimal configuration example on the docs site.

## Capabilities

### New Capabilities

- `logging`: library logging behavior — silent by default, lifecycle
  events (window, target, rows, durations) emitted when the host configures
  logging, and the no-secrets rule for every log record.

### Modified Capabilities

_None._ No existing spec requirement changes: the previous silence was
never specified as behavior, and no current requirement contradicts
emitting log records.

## Impact

- **SPEC.md**: not affected. Logging is out-of-band of the BALT 0.4
  contract — data plane, control contract, window semantics, idempotency
  and writer obligations are unchanged; emitting log records alters none of
  them.
- **pyproject.toml version**: not bumped by this change; the version moves
  with the next tagged release (additive feature landing after 0.4.0).
- **Code**: `src/balt/__init__.py` (NullHandler), `src/balt/_cli.py`,
  every module in `src/balt/writers/`, and the `extract()` method of all 89
  connectors — one mechanical insertion point per module — plus docs pages.
- **Dependencies**: none added.
- **Compatibility**: non-breaking. Without host logging configuration
  nothing is emitted; tests, the CLI error behavior, and all public
  signatures are unchanged.
