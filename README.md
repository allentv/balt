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
  Lakekeeper), **Delta Lake**, or plain **Parquet / CSV / JSONL**.
- **Zero-copy interop**: the data plane is Arrow IPC streaming end to end;
  Rust (PyO3) extractors plug in through the Arrow PyCapsule interface
  (`__arrow_c_stream__`).
- **Tiny surface**: core depends only on `pyarrow>=17.0.0`; destination SDKs are
  optional extras.

## Install

```bash
pip install "balt-etl[iceberg]"   # + pyiceberg
pip install "balt-etl[delta]"     # + deltalake (delta-rs)
pip install "balt-etl[postgres]"  # + psycopg (Postgres source connector)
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

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — data flow, connector guide, writer
  internals, Airflow on Kubernetes, connector testing, integration stack
- [SPEC.md](SPEC.md) — normative BALT 0.2 specification (RFC 2119)
- [AGENTS.md](AGENTS.md) — contributor and AI-agent rules: verification gates,
  the five-case connector checklist, the OpenSpec change workflow

## Integration stack

```bash
docker compose -f compose.integration.yaml up -d
# ready once migrate + bootstrap + warehouse init completed:
until curl -fsS http://localhost:8181/management/v1/warehouse | grep -q '"name":"balt"'; do sleep 2; done
pytest -m integration
docker compose -f compose.integration.yaml down -v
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

## Releasing

Push a version tag and
[.github/workflows/release.yml](.github/workflows/release.yml) does the
rest: it re-runs the check gate on the tagged commit, refuses the tag if it
disagrees with `project.version` in `pyproject.toml`, builds the sdist and
wheel, smoke-installs the wheel in a clean environment, and publishes to
PyPI through trusted publishing — no stored credentials.

```bash
# 1. Bump `version` in pyproject.toml (and the SPEC designation when the
#    contract changed), commit it.
# 2. Tag with the same version — a mismatched tag fails before building.
git tag v0.2.0
git push origin v0.2.0
```

One-time setup: create a PyPI account (2FA required) and register a trusted
publisher for this repository — workflow `release.yml`, environment `pypi`.
The first successful publish claims the `balt-etl` project name.

Never move or re-push a tag after a successful publish; ship a new patch
version instead.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
