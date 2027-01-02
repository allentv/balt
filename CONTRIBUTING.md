# Contributing to balt

Thanks for helping. This file is the human-facing entry point; the
machine-facing rules for coding agents live in [AGENTS.md](AGENTS.md), and the
full system design is in [ARCHITECTURE.md](ARCHITECTURE.md). The stability
promises we keep to users — versioning, deprecation windows, connector
support tiers — are in [docs/support.md](docs/support.md).

## Ground rules

- Apache 2.0 for everything. Core dependencies stay limited to
  `pyarrow>=17.0.0` and `pydantic-settings>=2.6` (see
  [ADR 0001](docs/adr/0001-core-dependency-policy.md)).
- Destination SDKs belong strictly inside `src/balt/writers/` behind optional
  extras; source-connector SDKs stay inside their one connector package as an
  optional extra, imported lazily ([ADR 0003](docs/adr/0003-cloud-sdks-in-connectors.md)).
- Schemas are declared as module-level frozen `StreamSpec` constants in
  `schemas.py` — never inferred from Pydantic models
  ([ADR 0002](docs/adr/0002-schemas-are-streamspec-constants.md)).

## Development setup

The toolchain is pinned by [mise.toml](https://github.com/allentv/balt/blob/main/mise.toml); uv owns the environment:

```bash
mise install         # python 3.15 + uv
mise run install     # uv sync --all-extras -> .venv
```

## Verification gate

Every change must pass before review — this is also the CI gate:

```bash
mise run check       # ruff check + pyrefly check + pytest -m "not integration"
```

Integration tests against the Docker stack are separate:

```bash
mise run integration # docker compose up + pytest -m integration
```

## Changing behavior: the OpenSpec workflow

Any change to the contract, CLI, writers, or SPEC.md obligations starts as an
OpenSpec change, not a drive-by edit:

1. `openspec list --json` — see what is in flight.
2. Propose the change (proposal + spec deltas + tasks).
3. Implement from its tasks, including the matching `SPEC.md` edit when the
   published contract changes.
4. Verify with `mise run check`, then archive so `openspec/specs/` reflects
   the code.

Docs-only or test-only changes that do not alter behavior skip this workflow.

## SPEC clause test bindings

Every numbered clause of [SPEC.md](SPEC.md) whose block contains a `MUST` or
`SHALL` is gated by `tests/test_spec_coverage.py` in the default unit run.
A gated clause must be **bound**: at least one test whose name carries the
clause id —

```python
def test_spec_4_3_iceberg_writer_never_emits_equality_deletes() -> None: ...
```

(pattern: `test_spec_<section>_<clause>_…`, so `test_spec_4_3_…` binds
clause 4.3) — or be listed in the `EXEMPT` table beside the registry with a
reason prefixed `process:` or `policy:`.

The check runs in both directions: adding or renumbering a SPEC clause with
no binding fails the suite; so does deleting or renaming the test that
carried a clause id; so does an exemption whose clause no longer exists or
whose reason lacks a reserved prefix. Failure messages name the clause and
restate the pattern above.

Both halves exist to make the 1.0 exit criterion a build, not a review
argument: the naming convention keeps every behavioral obligation one grep
away from its evidence, and the exemptions table is where the few clauses a
unit test cannot establish (release-time changelog discipline, §7.1) are
recorded explicitly instead of silently skipped. See
[docs/support.md](docs/support.md#versioning).

## Adding a connector

Connectors live in `src/balt/connectors/<name>/` (package layout:
`connector.py`, `schemas.py`, import-only `__init__.py`, `README.md`,
`CHANGELOG.md`). The short version:

- Implement the Connector Protocol structurally (`name`, `streams()`,
  `extract()`) — no base classes, no plugin registry.
- Declare an explicit `pa.Schema` with `tz="UTC"` timestamps; match it exactly
  on every batch, including zero-row windows.
- Derive every bound from `ExtractWindow` — never `datetime.now()` inside
  `extract()`.
- Include five test cases (populated, empty, idempotent rerun, error handling,
  schema drift) and call `assert_connector_contract` from `balt.testing`.
- Document the connector in its own README: endpoint mapping, environment
  variables, stream schemas.

`tests/test_connector_contract_gate.py` discovers every connector
automatically — a new connector cannot skip the harness. The full checklist
is in [AGENTS.md](AGENTS.md); start a connector by proposing an
`add-<name>-connector` OpenSpec change.

## Pull requests

- Keep commits scoped; one change per PR.
- `mise run check` green, no unrelated edits.
- User-visible behavior changes update the docs (`README.md`, `SPEC.md`,
  `ARCHITECTURE.md`, or the connector's README) in the same PR.