---
name: scaffold-connector
description: Generate the starting skeleton for a new balt source connector (package layout, five-case test file, contract-case module, README/CHANGELOG) via its bundled `scripts/scaffold_connector.py`. Use when the user asks to scaffold, generate, bootstrap, or "create the skeleton for" a connector — especially outside an OpenSpec change. To implement queued add-*-connector changes, use apply-connector-changes instead; to start a brand-new connector change, propose it first (openspec-propose).
allowed-tools: Bash(mise:*), Bash(python:*)
license: Apache-2.0
compatibility: requires mise (task `scaffold` wraps the bundled scripts/scaffold_connector.py)
metadata:
  author: balt
  version: "1.0"
---

# Scaffolding a connector

Order of operations for a NEW connector (AGENTS.md): propose the OpenSpec
change first (`openspec-propose`, name it `add-<name>-connector`), then
scaffold, then implement from the change's tasks. The scaffold is dev tooling —
it never touches the library's runtime behavior.

## Usage

```bash
mise run scaffold -- <kebab-name> --kind http   # default: stdlib urllib + transport= seam + BaseSettings
mise run scaffold -- <kebab-name> --kind sdk    # lazy SDK import + balt-etl[<module>] extra + connect= seam
# --target DIR to generate elsewhere (verification/smoke runs)
```

Name derivation rules (module, class, env prefix) are printed by
`--help` — do not restate them from memory; run it.

## What it generates (7 files)

```
src/balt/connectors/<module>/__init__.py     public re-exports
src/balt/connectors/<module>/schemas.py      declared StreamSpec placeholder (SCAFFOLD-marked)
src/balt/connectors/<module>/connector.py    kind-specific skeleton, extract() raises NotImplementedError
src/balt/connectors/<module>/README.md       env-var table, streams, API reference
src/balt/connectors/<module>/CHANGELOG.md    [Unreleased] entry
tests/test_<module>_connector.py             the five mandated cases + config tests
tests/contract_cases/<module>.py             CONNECTOR_NAME + factory — auto-discovered by the contract gate
```

- **Registration is automatic**: the contract gate scans
  `tests/contract_cases/*.py`; no shared file is ever edited (only `--kind sdk`
  prints a `pyproject.toml` snippet to paste — extras remain coordinator-owned
  in multi-change runs).
- **Import-safe by construction**: no module-level raises anywhere in the
  output, so a half-scaffolded connector fails loudly and locally at the gate
  (per-connector test param), never at collection for other connectors.
- Refuses to overwrite an existing target (exit 1); invalid names exit 2.

## After scaffolding (the actual work)

1. Fill `schemas.py` — schema-as-code, hand-declared `pa.Schema` (NEVER
   inferred; AGENTS.md rules: `tz="UTC"` on timestamps, `partition_by` +
   `overwrite_partition` on the window column).
2. Implement `extract()` per the change's `design.md`/`spec.md`.
3. Replace the SCAFFOLD fixture in `tests/contract_cases/<module>.py` with
   rows for the canonical window (2026-01-01T00:00Z → 01:00Z).
4. Make the five mandated cases pass, then scoped checks:
   `pytest tests/test_<module>_connector.py -q`,
   `ruff check src/balt/connectors/<module> tests/test_<module>_connector.py`,
   `pyrefly check src/balt/connectors/<module> tests/test_<module>_connector.py`.
5. Finish with `mise run check`; never leave the gate red.

For fan-out over multiple changes, checkbox discipline, and the coordinator
finish sequence, use `apply-connector-changes`.
