# Proposal

## Why

balt has a contract, writers, and a worked example connector, but no real
source connector ships with it — the first one has to prove that the contract
survives contact with an actual database. Postgres is the cheapest possible
first target: it already runs in `compose.integration.yaml` and an extraction
roundtrip against it is already proven in `tests/test_integration.py`. Along
side it, the protocol needs normative rules for source schema drift (columns
added, dropped, renamed, retyped), because a fixed `StreamSpec` plus a mutating
source table is exactly the case where a connector can silently emit wrong data
that schema equality cannot detect.

## What Changes

- New `balt.connectors.postgres`: a psycopg 3-backed connector extracting
  window-bounded streams with parameterized UTC predicates, server-side cursor
  batching, and spec-exact `pa.RecordBatch` output (including zero-row windows).
- New package directory `src/balt/connectors/` — the landing zone AGENTS.md
  never defined; the contract gate test (`tests/test_connector_contract_gate.py`)
  auto-discovers connectors from anywhere under `balt`, so the new connector
  becomes gated automatically.
- New optional extra `postgres = ["psycopg[binary]>=3.1"]`, folded into `all`.
  Core stays `pyarrow`-only.
- New normative schema-projection obligations (SPEC.md §2): connectors project
  exactly the columns declared by `StreamSpec.schema`; source columns that are
  not declared are ignored; declared columns absent from the source raise —
  never NULL-substituted; incompatible values fail at batch construction.
- Tests: the four-case unit suite (mocked psycopg against sanitized fixtures)
  plus one integration test against the compose Postgres, extending the
  existing seeded `balt_data.events` fixture.
- Docs: README install extra, ARCHITECTURE connector section.

## Capabilities

### New Capabilities

- `connectors/postgres`: extracting fixed-schema, window-bounded streams from
  a PostgreSQL source — configuration/credentials, parameterized window
  predicates, cursor batching, driver error translation, zero-row windows, and
  behavior when the source schema drifts from the declared stream schema.
- `stream-schema-projection`: how any connector maps source columns onto its
  declared `StreamSpec` — spec-driven projection, handling of added / dropped /
  renamed / retyped source columns, and the prohibition on substituting values
  for declared-but-absent columns.

### Modified Capabilities

(none — `openspec/specs/` contains no capabilities yet)

## Impact

- **SPEC.md: affected.** The projection and fail-loud-on-missing-column rules
  are protocol-level obligations for all connectors (a connector that
  NULL-fills a renamed column produces schema-conformant, wrong data that no
  existing check catches), so they land as new §2 requirements in SPEC.md, and
  the change tasks MUST include the matching SPEC.md edit. No existing
  requirement changes meaning.
- **pyproject.toml version: affected.** 0.1.0 → 0.2.0 per SPEC 7.1 — additive
  contract changes increment the minor version during 0.x (new optional extra,
  new §2 requirements, no incompatible change to §1–§4).
- **Code**: new `src/balt/connectors/postgres.py`; `pyproject.toml` extras;
  `tests/test_postgres_connector.py` + one case in `tests/test_integration.py`.
  `contracts.py`, `testing.py`, and the writers are untouched.
- **Dependencies**: `psycopg[binary]>=3.1` behind the `postgres` extra only;
  runtime `ImportError` points users at `pip install "balt[postgres]"`.
