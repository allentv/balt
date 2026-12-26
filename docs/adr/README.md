# Architecture Decision Records

Lightweight ADRs (Nygard format: Status / Context / Decision / Consequences)
for **cross-cutting, long-lived** decisions that amend repo policy or span
multiple OpenSpec changes.

## Process

- Change-scoped rationale stays in the change's `design.md` (archived with the
  change) — do **not** duplicate it here.
- A decision that changes repo policy (dependencies, schema philosophy,
  release process) gets an ADR here, and the OpenSpec change that implements
  it references the ADR number.
- Number sequentially `NNNN-title.md`; never edit a decision's substance after
  `Accepted` — supersede it with a new ADR that sets the old one's status to
  `Superseded by NNNN`.

## Template

```markdown
# NNNN. Title

Date: YYYY-MM-DD

## Status

Accepted | Superseded by NNNN

## Context

What forced the question; sources considered.

## Decision

The choice, stated imperatively.

## Consequences

What becomes easier/harder; what was rejected and why.
```

## Index

- [0001. Core dependency policy](0001-core-dependency-policy.md) — pyarrow-only extended to allow `pydantic-settings`; HTTP stays stdlib.
- [0002. Schemas are StreamSpec constants, not Pydantic models](0002-schemas-are-streamspec-constants.md) — declared schema-as-code; Pydantic only for config.
