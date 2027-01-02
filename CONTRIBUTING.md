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