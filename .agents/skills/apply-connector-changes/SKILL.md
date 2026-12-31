---
name: apply-connector-changes
description: Implement one or more `add-*-connector` OpenSpec changes in this repo end to end — intake from `openspec list`, per-change artifact reading, scaffolding, shared-file coordination, optional subagent fan-out, deferred checkboxes, and the final `mise run check` gate. Use when the user asks to apply/implement/start connector changes, "work through the connector queue", or names several add-*-connector changes at once. For a single non-connector change, use openspec-apply-change instead.
allowed-tools: Bash(openspec:*), Bash(mise:*), Bash(pytest:*), Bash(ruff:*), Bash(pyrefly:*), Bash(python:*)
license: Apache-2.0
compatibility: requires openspec CLI and mise (see mise.toml)
metadata:
  author: balt
  version: "1.1"
---

# Applying `add-*-connector` changes

This repo queues connector work as OpenSpec changes (`openspec list`), each with
proposal + `specs/connectors/<name>/spec.md` + design + tasks. The generic
workflow (status reads, checkbox discipline, lifecycle, archive) is
`openspec-apply-change`; this skill adds the repo-specific protocol that keeps
concurrent connector work from corrupting shared files.

## 1. Intake

1. `openspec list --json` — read the JSON even on non-zero exit; select the
   requested `add-*-connector` changes (default: first N in list order; always
   announce the selection and how to override).
2. Per change: `openspec status --change <name> --json`, then
   `openspec instructions apply --change <name> --json`.
3. Read all four artifacts before any edit: `proposal.md`,
   `specs/connectors/<name>/spec.md`, `design.md`, `tasks.md`. Design + spec are
   authoritative for behavior; `tasks.md` is the checklist (flip `- [ ]` → `- [x]`
   at the returned `sourcePath`/`line`, only when fully implemented).

## 2. Scaffold first

If the `scaffold-connector` skill is present (it bundles
`.agents/skills/scaffold-connector/scripts/scaffold_connector.py`), run it
before writing code:

```bash
mise run scaffold -- <kebab-name> --kind http   # stdlib urllib + transport= seam
mise run scaffold -- <kebab-name> --kind sdk    # lazy SDK import + balt-etl[<extra>] extra
```

It emits the five-file package (`__init__.py`, `schemas.py`, `connector.py`,
`README.md`, `CHANGELOG.md`), `tests/test_<module>_connector.py` with the five
mandated cases, and `tests/contract_cases/<module>.py`. Fill the declared-schema
placeholders (schema-as-code: never infer schemas, never leave `TODO`s — see
AGENTS.md).

## 3. Ownership rules (non-negotiable)

| File | Owner |
|---|---|
| `tests/contract_cases/<module>.py` | that change's implementer — one NEW file per change, never edits a sibling's |
| `src/balt/connectors/<name>/**`, `tests/test_<name>_connector.py` | that change's implementer |
| `openspec/changes/<name>/**` | that change's implementer (read-only across changes) |
| `pyproject.toml` (extras, `all`, `dev`) | coordinator only — batched after all changes report |
| `tests/test_connector_contract_gate.py` | nobody — discovery-only (~140 lines; registers modules that declare both `CONNECTOR_NAME` and `factory`) |
| `src/balt/connectors/__init__.py` | nobody — it is import-free by design |

Never run `pytest tests/test_connector_contract_gate.py` before every
discovered connector has a contract case or is no-arg constructible; a
half-built sibling connector fails the whole gate run. Duplicate
`CONNECTOR_NAME`s across contract-case modules fail at collection by design.

## 4. Fan-out protocol (2+ changes)

One subagent per change, in a single `tasks[]` batch. Each task must state:
its change dir and the four artifacts to read; ONE pinned house exemplar (per
the Context discipline rules below); the forbidden shared files; and the
report format:

1. tasks completed (checkbox count),
2. scoped verification results verbatim:
   `pytest tests/test_<name>_connector.py -q`,
   `ruff check src/balt/connectors/<name> tests/test_<name>_connector.py`,
   `pyrefly check src/balt/connectors/<name> tests/test_<name>_connector.py`,
3. `tests/contract_cases/<module>.py` status — scaffold-generated, or paste the
   module content (`CONNECTOR_NAME` = exact class name, `factory(monkeypatch)`
   returning a configured connector with fake transport/fixtures for the
   canonical window `2026-01-01T00:00Z` → `2026-01-01T01:00Z`),
4. exact `pyproject.toml` changes or "none",
5. deviations/blockers — reported, never improvised past design.md.

Subagents must leave unchecked (coordinator finishes them): any
`pyproject.toml` task and the three verification gates (`ruff check src tests`,
`pyrefly check src tests`, `pytest -m "not integration"`). Contract-case
registration IS the subagent's own task (it is a new file). Subagents never run
the full suite or the gate test mid-flight.

### Context discipline (task-template rules)

Read-phase bloat is the batch's main tail risk: in the 2026-12-31 batch one
implementer reached 428K context with a mid-flight compaction and finished 5x
slower than the median, ~all of it from over-reading exemplars and repeated
probing. Every fan-out task brief MUST:

1. **Pre-distill the house pattern into the shared `context`** instead of
   making each implementer re-derive it from sources. Include verbatim: the
   transport-seam shapes in use (`(url, headers) -> (status, body)` HTTP;
   `(method, url, headers, body) -> bytes`; `(method, url, headers, body) ->
   TransportResponse(status, body, headers)`; `connect=` for SDK-kind), the
   five-case test structure around `assert_connector_contract`, the
   `_BATCH_ROWS = 10_000` batching/slicing pattern, and the `sys.modules`
   (or `module=None`) trick for faking lazy optional SDK imports.
2. **Pin exactly one exemplar** by connector kind, read as line ranges, never
   whole-file: HTTP → `gong/`; SDK → `bigquery/`; file-format connectors
   (object stores decoding CSV/JSONL/Parquet) → `sftp/`. Add ONE
   `tests/test_*_connector.py` and ONE `tests/contract_cases/*.py` only when
   the pinned exemplar's folder does not already show the pattern. Forbid
   reading sibling connectors beyond the pinned one.
3. **Cap the probe loop.** Experiments (eval cells) only for behaviors
   design.md leaves unspecified; all questions for one concern batched into a
   single cell; never re-probe what the pinned exemplar already answers.
4. **Do not re-read scaffold output.** The scaffold is deterministic — grep
   the generated files for `TODO`/`SCAFFOLD` markers (placeholder lines)
   instead of reading all five end-to-end.
5. **Scout escape hatch.** If an implementer's read phase exceeds ~10 file
   reads or research is still running after its first minutes, it MUST
   finish the inventory via a nested read-only `scout` subagent and consume
   the summary — reading directly only the files it must edit or assert on.
   Falls back to direct ranged reads if `scout` is unavailable to it.

## 5. Coordinator finish (after every implementer reports)

1. Verify every change's `tests/contract_cases/<module>.py` exists and its
   `CONNECTOR_NAME` matches the connector class; add any reported-by-snippet
   modules in one pass.
2. Apply all `pyproject.toml` extras (`<name> = [...]`, extend `all`, dev
   additions) in one pass; if extras changed, refresh `uv.lock` (`uv lock` —
   CI runs `uv sync --all-extras`).
3. Run the gate once: `pytest tests/test_connector_contract_gate.py -q`
   (identical parametrization ids expected).
4. Run the repo gate: `mise run check` (= `ruff check src tests` +
   `pyrefly check src tests` + `pytest -m "not integration"`). Fix failures in
   the owning change's files; re-run until green.
5. Mark the deferred checkboxes in each `tasks.md` (pyproject task,
   5.1/5.2/5.3) and rerun `openspec instructions apply --change <name> --json`
   to confirm `state: "all_done"` per change.
6. Report per change: tasks completed this session, N/M, scoped + full check
   results with exact commands. Suggest review, then archive via
   `openspec-archive-change` (never archive unverified work).

## 6. Verification rules

- Mid-flight: scoped checks only, seconds, on the implementer's own files.
- After the last shared edit: the gate test + `mise run check`, once; never
  yield with red checks.
- A reported user-visible failure is fact — reproduce it once before editing.
- Behavior change with no named command → the test files exercising it.
