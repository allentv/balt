# balt

[![CI](https://github.com/allentv/balt/actions/workflows/ci.yml/badge.svg)](https://github.com/allentv/balt/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/balt-etl.svg)](https://pypi.org/project/balt-etl/)
[![Python](https://img.shields.io/pypi/pyversions/balt-etl.svg)](https://pypi.org/project/balt-etl/)
[![License](https://img.shields.io/github/license/allentv/balt)](https://github.com/allentv/balt/blob/main/LICENSE)

> **Beta** — usable, but pre-1.0: the API and the BALT 0.4 specification
> may change without notice. Pin a version, read the release notes before
> upgrading, and don't route your most critical pipelines through it yet.

**Bounded Arrow Loading Transport — a thin Apache 2.0 connector contract for loading external sources into Iceberg and Delta from Airflow, with no Fivetran or Airbyte server required.**

balt is not a server and not a control plane. It is a small Python package that
your existing orchestrator already runs:

- **A connector contract** (`balt.contracts`): fixed-schema Arrow streams
  extracted over bounded, timezone-aware windows — structurally typed, no base
  classes, no plugin registry.
- **A writer layer** (`balt.writers`): append / partition overwrite / merge into
  **Apache Iceberg** (Databricks Unity Catalog, AWS Glue Iceberg REST,
  Lakekeeper, Amazon S3 Tables), **Delta Lake**, plain
  **Parquet / CSV / JSONL**, relational/embedded tables
  (**PostgreSQL, MySQL, SQL Server, SQLite, DuckDB**), or cloud
  warehouses (**ClickHouse, BigQuery, Snowflake**).
- **Zero-copy interop**: the data plane is Arrow IPC streaming end to end;
  Rust (PyO3) extractors plug in through the Arrow PyCapsule interface
  (`__arrow_c_stream__`).
- **Tiny surface**: core depends only on `pyarrow>=17.0.0`; destination SDKs are
  optional extras.

## Supported sources

**89 connectors** ship today — all fixed-schema, window-bounded, and
destination-agnostic. 64 of them run on the standard-library HTTP transport
with no extra dependencies; the 25 with native drivers install through their
extra (see [Install](#install)). Every connector package carries its own README
documenting the endpoint mapping, environment variables, and exact stream
schemas.

| Category | Connectors |
| --- | --- |
| Databases, warehouses & catalogs | Postgres, MySQL, SQL Server, Redshift, BigQuery, Snowflake, ClickHouse, Elasticsearch, Neo4j, AWS Glue, Iceberg |
| Files & object storage | SFTP, Azure Blob Storage, Google Cloud Storage |
| Messaging & queues | Kafka, RabbitMQ, Amazon SQS, Google Pub/Sub |
| Search, caches & vector | Algolia, Redis, Valkey, Qdrant, Pinecone, Chromadb |
| Advertising & app stores | Apple Ads, Google Ads, Facebook Ads, Facebook Marketing, LinkedIn Ads, X Ads, Instagram, YouTube Analytics, AppsFlyer, App Store Connect, Google Play Console |
| Analytics & product | Amplitude, Mixpanel, PostHog, Segment, Google Analytics, Statsig |
| AI platforms | Fireworks, Cursor |
| Marketing & SEO | Marketo, Iterable, ConvertKit (Kit), Mailgun, SendGrid, OneSignal, Bitly, Twilio, Google Search Console |
| CRM & sales | Salesforce, HubSpot, Pardot, Zoho, Gong |
| E-commerce & finance | Shopify, Square, Commercetools, Xero, Zuora Billing, RevenueCat, Navan |
| HR & people | Ashby, Deputy, Employment Hero, HiBob, Workday |
| Dev tools & CI/CD | GitHub, Jira, Buildkite, Jenkins, dbt, LaunchDarkly, Vercel |
| Support & collaboration | Zendesk, Intercom, ServiceNow, Slack, Zoom, Confluence, Productboard |
| Identity, security & compliance | Okta, Auth0, Kisi, SafetyCulture |
| Forms & web | Typeform, Webflow |

## Supported writers

| Writer | Loads into | Extra |
| --- | --- | --- |
| `balt.writers.iceberg` | Apache Iceberg — Databricks Unity Catalog, AWS Glue Iceberg REST, Lakekeeper, Amazon S3 Tables | `iceberg` |
| `balt.writers.delta` | Delta Lake (delta-rs) | `delta` |
| `balt.writers.files` | Parquet, CSV, JSONL files | — |
| `balt.writers.postgres` | PostgreSQL | `postgres` |
| `balt.writers.mysql` | MySQL | `mysql` |
| `balt.writers.sqlserver` | SQL Server | `sqlserver` |
| `balt.writers.sqlite` | SQLite | — |
| `balt.writers.duckdb` | DuckDB | `duckdb` |
| `balt.writers.bigquery` | Google BigQuery | `bigquery` |
| `balt.writers.clickhouse` | ClickHouse | `clickhouse` |
| `balt.writers.snowflake` | Snowflake | `snowflake` |

Details per writer — load modes, partitioning, catalog configs — are in
[ARCHITECTURE.md](ARCHITECTURE.md#writers).

## Install

> **Requires Python ≥3.13** (`requires-python` in `pyproject.toml`). Check the
> interpreter inside your orchestrator image before installing — `python -V`
> must report 3.13 or newer, or pip fails the resolution with no fallback.

```bash
pip install "balt-etl"       # core: 64 stdlib-HTTP connectors + Parquet/CSV/JSONL and SQLite writers
pip install "balt-etl[all]"  # every extra below

# destinations
pip install "balt-etl[iceberg]"   # pyiceberg — Iceberg writer (Unity Catalog, Glue REST, Lakekeeper, S3 Tables) + Iceberg source
pip install "balt-etl[delta]"     # deltalake (delta-rs)
pip install "balt-etl[duckdb]"    # duckdb writer (SQLite writer needs nothing)

# sources with native drivers — databases & warehouses
pip install "balt-etl[postgres,redshift,mysql,sqlserver,bigquery,snowflake,clickhouse,neo4j]"

# sources with native drivers — messaging, caches, search & vector
pip install "balt-etl[kafka,rabbitmq,aws-sqs,google-pubsub,redis,valkey,elasticsearch,algolia,qdrant,pinecone,chromadb]"

# sources with native drivers — storage & misc
pip install "balt-etl[sftp,azure-blob-storage,google-cloud-storage,aws-glue,app-store-connect]"
```

A source extra doubles as the writer extra of the same name (`postgres`,
`mysql`, `sqlserver`, `bigquery`, `snowflake`, `clickhouse`).

## Quickstart

```python
from balt import ExtractWindow
from balt.writers.iceberg import write_iceberg

window = ExtractWindow(
    start=...,  # e.g. Airflow data_interval_start
    end=...,    # ...and data_interval_end
    partition_column="event_date",
)
connector = MyConnector()  # any balt.Connector implementation
spec = connector.streams()[0]

write_iceberg(
    spec,
    connector.extract(spec.name, window),
    table="demo.events",
    catalog_name="lakekeeper",  # the same code targets "uc" and "glue" too
    catalog_config={
        "type": "rest",
        "uri": "http://localhost:8181/catalog",
        "warehouse": "balt",
        "s3.vended-credentials-enabled": "true",
    },
)
```

The full walkthroughs — a CLI-backed vendor connector, the Delta and file
writers, and an Airflow `KubernetesPodOperator` deployment — live in
[ARCHITECTURE.md](ARCHITECTURE.md).

## Examples

Copy-pastable pipelines — plain Python, Airflow, Prefect, Dagster, Luigi, and
Temporal — live in [examples/](examples/README.md), with install lines,
required environment variables, and how to run each against the local
integration stack.

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — data flow, connector guide, writer
  internals, Airflow on Kubernetes, connector testing, integration stack,
  release process
- [docs/compare.md](docs/compare.md) — balt vs Fivetran and Airbyte: where
  each runs, how each is priced, and when the managed tools win
- [SPEC.md](SPEC.md) — normative BALT 0.4 specification (RFC 2119)
- [docs/support.md](docs/support.md) — support & stability policy:
  versioning, deprecation windows, connector support tiers, triage
- [SECURITY.md](SECURITY.md) — vulnerability reporting and supported versions
- [AGENTS.md](AGENTS.md) — contributor and AI-agent rules: verification gates,
  the five-case connector checklist, the OpenSpec change workflow

## Integration stack

```bash
docker compose -f integration.compose.yaml up -d
# ready once migrate + bootstrap + warehouse init completed (this also covers
# bucket creation), then once every new service answers its health endpoint:
until curl -fsS http://localhost:8181/management/v1/warehouse | grep -q '"name":"balt"'; do sleep 2; done
until curl -fsS http://localhost:8282/q/health >/dev/null 2>&1; do sleep 2; done      # Polaris
until curl -fsS http://localhost:8123/ping >/dev/null 2>&1; do sleep 2; done          # ClickHouse
until python3 -c "import socket; socket.create_connection(('127.0.0.1', 3306), 2).close()" 2>/dev/null; do sleep 2; done  # MySQL
until curl -fsS http://localhost:9050/bigquery/v2/projects/balt_test/datasets/balt >/dev/null 2>&1; do sleep 2; done  # BigQuery emulator
pytest -m integration
docker compose -f integration.compose.yaml down -v
```

Or `mise run integration`. What the stack runs is described in
[ARCHITECTURE.md](ARCHITECTURE.md#integration-stack).

Snowflake can't run in compose — it needs a real account. Its live suite
(`tests/test_integration_snowflake.py`) skips unless `BALT_SNOWFLAKE_*` is
exported, then `mise run integration-snowflake` runs it. In CI it executes
only through the manually dispatched
[snowflake workflow](.github/workflows/snowflake.yml) (Actions → *snowflake*
→ *Run workflow*), gated on repository secrets `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_DATABASE`,
`SNOWFLAKE_SCHEMA`, `SNOWFLAKE_WAREHOUSE` (optional: `SNOWFLAKE_ROLE`) — a
dispatch without them fails naming each missing secret, and the suite never
runs on pushes or PRs.

## Development

The toolchain is pinned by [mise.toml](https://github.com/allentv/balt/blob/main/mise.toml) (mise) and the Python
environment is owned by uv (`pyproject.toml` + `uv.lock`):

```bash
mise install         # python 3.15 + uv, per mise.toml
mise run install     # uv sync --all-extras  -> .venv + uv.lock
mise run check       # ruff + pyrefly + unit tests
mise run integration # compose stack + integration tests
```

Or with plain uv:

```bash
uv sync --all-extras
uv run ruff check src tests
uv run pyrefly check src tests
uv run pytest -m "not integration"
```

Spec-driven development: this repo uses
[OpenSpec](https://github.com/Fission-AI/OpenSpec) (`openspec/`); AI agents
should follow the change workflow in [AGENTS.md](AGENTS.md).

Runtime observability: balt is silent until your app configures logging for
the `balt.*` logger hierarchy — load lifecycle at INFO, per-batch and
vendor-CLI detail at DEBUG, no secrets in any record. See
[docs/logging.md](docs/logging.md).

## Contributing

Human or agent, start with [CONTRIBUTING.md](CONTRIBUTING.md) — dev setup, the
verification gate, the OpenSpec workflow, and the connector checklist.

## License

Apache License 2.0 — see [LICENSE](https://github.com/allentv/balt/blob/main/LICENSE).
