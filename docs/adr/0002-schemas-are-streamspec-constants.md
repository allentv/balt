# 0002. Schemas are StreamSpec constants, not Pydantic models

Date: 2026-12-26

## Status

Accepted

## Context

Review asked why stream schemas are module-level variables rather than a
dataclass or Pydantic class. Research into data-engineering practice
(2024–2026) found the mainstream pattern to be **declared schema-as-code
validated at the boundary** — data contracts (dbt model contracts, ODCS,
Fowler's data-contracts pattern, Dagster asset checks) and Arrow guidance to
declare, never infer. Pydantic-model → `pa.Schema` derivation exists only as
a bridge niche (`pydantic-to-pyarrow`, LanceDB `pydantic_to_schema`) and
covers column types only — not `partition_by`, `primary_key`, `write_mode`,
or tz-precise Arrow types. Registry/codegen (Avro/Protobuf) fits cross-team
platform scale, not an in-process connector library.

## Decision

Stream schemas stay as module-level frozen `StreamSpec` constants in each
connector's `schemas.py`. `StreamSpec` (`src/balt/contracts.py`,
`@dataclass(frozen=True, slots=True)`) **is** the dataclass holding
`schema: pa.Schema` plus load semantics, validated in `__post_init__`.
Pydantic is not used to define or derive schemas; its role in this repo is
ADR-0001's config settings.

## Consequences

- Single source of truth; drift is caught by
  `batch.schema.equals(spec.schema, check_metadata=False)` in the contract
  gate and `assert_connector_contract`.
- No pydantic→Arrow translation layer to maintain or a second schema source
  to keep in sync.
- Recorded as a rule in AGENTS.md "Schema Definition"; change-scoped schema
  rationale remains in each change's `design.md`.
