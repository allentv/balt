---
title: What is balt?
description: balt is a thin Apache 2.0 connector contract for loading external sources into Iceberg and Delta from orchestrators, with no Fivetran or Airbyte server.
---

# What is balt?

Bounded Arrow Loading Transport — a thin Apache 2.0 connector contract for
loading external sources into Iceberg and Delta from Airflow, with no Fivetran
or Airbyte server required. balt is not a server and not a control plane; it is
a small Python package that your existing orchestrator already runs.

<span class="stamp-wip">Pre-1.0 — API may change</span>

Usable, but pre-1.0: the API and the BALT 0.4 specification may change
without notice. Pin a version, read the release notes before upgrading, and
don't route your most critical pipelines through it yet.

## How it works

- **A connector contract** (`balt.contracts`): fixed-schema Arrow streams
  extracted over bounded, timezone-aware windows — structurally typed (a
  `name`, `streams()`, and `extract()`), no base classes, no plugin registry.
- **A writer layer** (`balt.writers`): append, partition overwrite, or merge
  into Apache Iceberg (Databricks Unity Catalog, AWS Glue Iceberg REST,
  Lakekeeper, Amazon S3 Tables), Delta Lake, plain Parquet / CSV / JSONL,
  relational and embedded tables (PostgreSQL, MySQL, SQL Server, SQLite,
  DuckDB), or cloud warehouses (ClickHouse, BigQuery, Snowflake).
- **Arrow IPC end to end**: the data plane is Arrow IPC streaming from extract
  to writer; Rust (PyO3) extractors plug in through the Arrow PyCapsule
  interface (`__arrow_c_stream__`) without copying.
- **Tiny core surface**: core depends only on `pyarrow>=17.0.0` and
  `pydantic-settings>=2.6`; destination SDKs are optional extras.

89 connectors ship today — all fixed-schema, window-bounded, and
destination-agnostic. 64 run on the standard-library HTTP transport with no
extra dependencies; the 25 with native drivers install through their extra.

## Where next

- [Compare](/docs/compare) — balt vs Fivetran and Airbyte: where each runs,
  how each is priced, and when the managed tools win.
- [Quickstart](/docs/quickstart) — install, run GitHub to Parquet, then load
  the same stream into Iceberg.
- [Connectors](/docs/connectors/catalog) — the full catalog of supported
  sources.
- [Running in orchestrators](/docs/guides/orchestration) — Airflow, Prefect,
  Dagster, Luigi, Temporal patterns.
- [BALT specification](/SPEC) — the normative contract balt implements.