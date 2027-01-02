---
title: Support & stability policy
description: What balt promises before 1.0 — versioning, deprecation windows, connector support tiers, and issue triage.
---

# Support & stability policy

This page is the full set of support and stability commitments for balt
(`balt-etl` on PyPI), for all `0.x` releases. Pre-1.0 still applies — see the
beta warning on [the front page](/docs/intro) — but these are the rules we
hold ourselves to while pre-1.0. Vulnerability reporting is separate and lives
in [SECURITY.md](https://github.com/allentv/balt/blob/main/SECURITY.md).

balt is distributed under [Apache License 2.0](https://github.com/allentv/balt/blob/main/LICENSE);
the license is the no-warranty baseline this policy sits on top of.

## Versioning

Every release is `0.MINOR.PATCH`.

- **Breaking changes** to the public API bump `MINOR`.
- **Backward-compatible changes** — additive features, fixes, performance
  work — bump `PATCH`.
- A breaking change never implicitly forces `1.0`. `1.0` means the contract
  in [SPEC.md](/SPEC) is frozen and future breaks follow a stricter policy.
- **`1.0` exit criterion**: `1.0 = SPEC.md frozen and the spec-coverage
  registry green` — every MUST/SHALL clause of SPEC.md is bound to a test
  named for it (`test_spec_<section>_<clause>_…`) or an explicit, reasoned
  exemption, enforced by `tests/test_spec_coverage.py` in the default unit
  gate. The freeze ships only when that gate is green.
- The security policy's
  [latest-release-line-only rule](https://github.com/allentv/balt/blob/main/SECURITY.md)
  carries to `1.x` unchanged: pre-1.0 or not, only the newest release line
  receives security fixes.
- Every breaking change ships with migration notes in its
  [GitHub release](https://github.com/allentv/balt/releases).

The **public API** is:

- names exported from `balt`, `balt.contracts`, `balt.writers`,
  `balt.testing`, and each connector package's `__init__.py`;
- documented constructor arguments, settings/environment variables, and `balt`
  CLI commands;
- behavior mandated by [SPEC.md](/SPEC).

Not public: private module layout, exact error-message wording, and anything
undocumented. Those may change in any release.

## Deprecation

Anything in the public API is deprecated for at least **one `MINOR` release**
before removal:

1. the deprecation release emits a warning at the use site and records a
   migration note in the release notes;
2. removal happens no earlier than the next `MINOR` release after that.

## Connector support tiers

Every connector — both tiers — gets the same declared-schema guarantees:
fixed `StreamSpec` schemas, strict window bounds, and the contract gate
(`tests/test_connector_contract_gate.py`). The tiers differ only in how much
of the path is exercised against a live service.

**Verified** — the load path runs end to end in CI's integration job
(`pytest -m integration` against `integration.compose.yaml`):

- sources: Postgres, MySQL, ClickHouse, Iceberg, BigQuery
- writers: Parquet/CSV/JSONL, PostgreSQL, MySQL, ClickHouse, Iceberg,
  Delta Lake, BigQuery

*(as of BALT 0.4 — the list grows with the integration suite. BigQuery runs
against the [goccy BigQuery emulator](https://github.com/goccy/bigquery-emulator)
in the compose stack rather than Google's service; one write branch — the
day-partition decorator load — is not emulated and stays unit-tested only,
pinned as a strict xfail in the integration suite.)*

**Standard** — everything else: contract-gate plus the five-case unit suite
against mocked transports, so schema and window behavior are enforced, but
live endpoint behavior is not exercised in CI.

*Snowflake sits here while its live suite waits for credentials: unlike every
Verified surface, it cannot run in the compose stack, so its real-account
tests execute only through the manually dispatched
[`snowflake` workflow](https://github.com/allentv/balt/blob/main/.github/workflows/snowflake.yml),
gated on repository secrets (`SNOWFLAKE_{ACCOUNT,USER,PASSWORD,DATABASE,SCHEMA,WAREHOUSE}`)
and skipped everywhere else. The first green run of that workflow promotes it
to Verified — the criterion below stays structural, it just has to actually
have run once.*

The criterion is structural, not a curated list: a surface is **Verified**
exactly when its live tests run in CI. Adding integration tests promotes a
connector; there is no other way to change tier.

## Issue triage

- Triage is **best effort**: issues are read and acknowledged when possible,
  with no time commitment.
- Bugs with a minimal reproduction on a Verified surface get looked at first.
- Suspected vulnerabilities go through
  [GitHub Security Advisories](https://github.com/allentv/balt/security/advisories/new),
  not issues — see [SECURITY.md](https://github.com/allentv/balt/blob/main/SECURITY.md)
  for those response targets.

## Releases

[GitHub Releases](https://github.com/allentv/balt/releases) are the canonical
release notes, including migration notes for breaking changes; PyPI carries
the artifacts, published through trusted publishing (no long-lived tokens —
see the [release specification](https://github.com/allentv/balt/blob/main/openspec/specs/release/spec.md)).

---

See also: [SPEC.md](/SPEC) (the normative contract) ·
[ARCHITECTURE.md](/ARCHITECTURE) (writers, testing, release process) ·
[allentv/balt](https://github.com/allentv/balt) on GitHub
