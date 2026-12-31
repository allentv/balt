# balt

[![PyPI](https://img.shields.io/pypi/v/balt-etl.svg)](https://pypi.org/project/balt-etl/)

> ⚠️ **Work in progress** — balt is under active pre-1.0 development and is
> not production-ready. The API and the BALT 0.2 specification may change
> without notice.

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

## Install

```bash
pip install "balt-etl[iceberg]"   # + pyiceberg (also: S3 Tables via REST catalog)
pip install "balt-etl[delta]"     # + deltalake (delta-rs)
pip install "balt-etl[postgres]"  # + psycopg (Postgres source + writer)
pip install "balt-etl[bigquery]"   # + google-cloud-bigquery (BigQuery source + writer)
pip install "balt-etl[mysql]"     # + PyMySQL (MySQL source + writer)
pip install "balt-etl[sqlserver]" # + python-tds (SQL Server source + writer)
pip install "balt-etl[neo4j]"     # + neo4j (Neo4j source)
pip install "balt-etl[duckdb]"    # + duckdb (DuckDB writer; SQLite needs nothing)
pip install "balt-etl[clickhouse]" # + clickhouse-connect (ClickHouse source + writer)
pip install "balt-etl[snowflake]" # + snowflake-connector-python (Snowflake source + writer)
pip install "balt-etl[app-store-connect]" # + pyjwt[crypto] (App Store Connect source)
pip install "balt-etl[all]"       # every extra
```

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
- [SPEC.md](SPEC.md) — normative BALT 0.2 specification (RFC 2119)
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
pytest -m integration
docker compose -f integration.compose.yaml down -v
```

Or `mise run integration`. What the stack runs is described in
[ARCHITECTURE.md](ARCHITECTURE.md#integration-stack).

## Development

The toolchain is pinned by [mise.toml](mise.toml) (mise) and the Python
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

## License

Apache License 2.0 — see [LICENSE](LICENSE).
