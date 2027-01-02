# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

VitePress + pnpm, published to GitHub Pages (user's explicit choice,
2026-12-31; switched same day from Docusaurus for the Vite toolchain —
second-scale builds, instant dev reload).

## Users

Primary: data engineers evaluating or adopting balt — mid-investigation,
comparing it against Fivetran/Airbyte, checking whether their source has a
connector and whether the load path reaches their catalog. *[inferred from
README/SPEC, not separately confirmed]*

Secondary: contributors and coding agents extending the repo (AGENTS.md is
their current entry point). *[inferred]*

## Product Purpose

balt (Bounded Arrow Loading Transport) is a thin Apache 2.0 connector contract
for loading external sources into Iceberg and Delta from an existing
orchestrator (Airflow and friends) with no Fivetran or Airbyte server
required. The docs site exists so a visitor can understand the mechanism,
install the right extra, run a quickstart, and find their connector without
reading the source tree. *[confirmed from README and the user's content-scope
answer]*

## Positioning

No server, no control plane: balt is a small Python package the orchestrator
already runs. The data plane is Arrow IPC streaming end to end; core depends
only on `pyarrow>=17.0.0` and `pydantic-settings>=2.6`; destination SDKs are
optional extras. *[confirmed from README/pyproject]*

## Operating Context

- Python 3.13+ (toolchain pinned by mise, environment owned by uv).
- Orchestrators: Airflow, Prefect, Dagster, Luigi, Temporal (examples/).
- Local Docker integration stack (Lakekeeper, Polaris, ClickHouse, MySQL,
  Postgres, S3-compatible store).
- Spec-driven repo: OpenSpec changes gate all behavior edits; CI runs
  ruff + pyrefly + pytest. *[confirmed from AGENTS.md/mise.toml]*

## Capabilities and Constraints

- Confirmed docs-site content: intro & quickstart, connector catalog (all 89
  connectors, generated from source), architecture & writer guide, BALT 0.4
  protocol spec, ADRs, examples. *[user answer, 2026-12-31]*
- Confirmed host: GitHub Pages via Actions. *[user answer]*
- Confirmed visitor jobs: evaluate vs Fivetran/Airbyte, find their source in
  the catalog, run the quickstart, understand the contract, contribute — the
  spec is reference material, not the front door. *[user answer]*
- Confirmed navigation: task-based (Get started → Connectors → Guides →
  Reference). *[user answer]*
- Confirmed "feels wrong": marketing fluff, untouched default template, buried
  pre-1.0 warning, dead-end pages without GitHub/source links, voice drift
  from the README register, incomplete examples and tutorials. *[user answer]*
- The pre-1.0 "work in progress" warning must be preserved on public surfaces.
- Apache 2.0; no new runtime dependencies for the Python package itself.
- Docusaurus adds a Node toolchain to a pure-Python repo — build tooling only,
  never a package runtime dependency. *[accepted tradeoff, user's stack choice]*
- Open decisions: none for the docs site; site URL assumes
  `allentv.github.io/balt` per repo remote (github.com/allentv/balt). *[inferred]*

## Brand Commitments

- Name: balt (PyPI package `balt-etl`), GitHub `allentv/balt`.
- Voice: terse, technical, evidence-first — exact files, numbers, and
  constraints; no marketing filler (README register). *[inferred from README]*
- No logo, brand assets, or design tokens exist in the repo today. *[absence
  observed 2026-12-31]*

## Evidence on Hand

- README.md (badges, positioning, support matrices written 2026-12-31).
- ARCHITECTURE.md (data flow, connector guide, writers, Airflow, testing,
  integration stack, release process).
- SPEC.md (normative BALT 0.4, RFC 2119).
- docs/adr/ (0001 dependency policy, 0002 StreamSpec schemas, 0003 cloud SDKs).
- examples/ (plain Python, Airflow, Prefect, Dagster, Luigi, Temporal).
- 89 connector packages, each with README.md + CHANGELOG.md; 156 runtime
  stream specs (133 source-level StreamSpec literals + 23 contract-case
  supplied).
- CONTRIBUTING.md (written 2026-12-31).
- Absences: no logo, screenshots, testimonials, or design system. Do not
  fabricate any.

## Product Principles

*[inferred from repository evidence, not separately confirmed]*

1. Contract first: declared, validated schemas beat inference at the boundary.
2. No server: the orchestrator that already runs your pipeline runs the load.
3. Tiny surface: dependencies stay minimal; everything heavy is an extra.
4. Spec-driven change: public behavior changes travel through OpenSpec and
   SPEC.md, never drive-by.
5. Show, don't claim: mechanisms demonstrated with runnable examples.