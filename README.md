# balt

**Bounded Arrow Loading Transport — a thin Apache 2.0 connector contract for loading external sources into Iceberg and Delta from Airflow, with no Fivetran or Airbyte server required.**

balt is not a server and not a control plane. It is a small Python package that
your existing orchestrator already runs:

- **A connector contract** (`balt.contracts`): connectors declare fixed-schema
  Arrow streams and extract them over bounded, timezone-aware windows —
  structurally typed, no base classes, no plugin registry.
- **A writer layer** (`balt.writers`): append / partition overwrite / merge into
  **Apache Iceberg** (Databricks Unity Catalog, AWS Glue Iceberg REST,
  Lakekeeper…), **Delta Lake**, or plain **Parquet / CSV / JSONL** files.
- **Zero-copy interop**: the data plane is Arrow IPC streaming end to end;
  Rust (PyO3) extractors plug in through the Arrow PyCapsule interface
  (`__arrow_c_stream__`).
- **Tiny surface**: core depends only on `pyarrow>=17.0.0`; destination SDKs are
  optional extras. Normative spec: [SPEC.md](SPEC.md).

## Install

```bash
pip install "balt[iceberg]"   # + pyiceberg
pip install "balt[delta]"     # + deltalake (delta-rs)
pip install "balt[all]"       # both
```

## Minimal CLI connector

A connector wrapping a third-party `vendorctl` binary that dumps JSONL. Note
there is no `datetime.now()` anywhere: every bound comes from the window.

```python
import pyarrow as pa
from pyarrow import json as pa_json

from balt import ExtractWindow, StreamSpec
from balt._cli import run_cli


class VendorCliConnector:
    """Wraps a third-party vendor CLI."""

    name = "vendor-cli"
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_date", pa.date32(), nullable=False),
            pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("payload", pa.string()),
        ]
    )

    def streams(self) -> tuple[StreamSpec, ...]:
        return (
            StreamSpec(
                name="events",
                schema=self.schema,
                write_mode="overwrite_partition",  # idempotent retries/backfills
                partition_by=("event_date",),
            ),
        )

    def extract(self, stream: str, window: ExtractWindow):
        if stream != "events":
            raise KeyError(stream)
        # The binary is resolved at call time (FileNotFoundError names it if
        # missing); the dump lives in a scratch dir cleaned up on success and
        # failure; non-zero exits raise CliExecutionError including stderr.
        raw = run_cli(
            "vendorctl",
            [
                "export",
                "--start", window.start.isoformat(),
                "--end", window.end.isoformat(),
                "--out", "dump.jsonl",
            ],
            timeout=300,
            output_file="dump.jsonl",
        )
        if not raw.strip():  # zero-row window -> valid empty stream
            return iter(())
        table = pa_json.read_json(pa.py_buffer(raw)).cast(self.schema)
        return iter(table.to_batches())  # fixed-schema RecordBatches
```

Contract rules (enforced by `StreamSpec` / `balt.testing`):

- every timestamp column is `tz="UTC"`; windows are half-open `[start, end)`,
  timezone-aware, `end > start`;
- `write_mode="merge"` requires a non-empty `primary_key`;
- yielded batches match `spec.schema` exactly (`check_metadata=False`),
  including on zero-row windows.

## Writing data

```python
from balt import ExtractWindow
from balt.testing import assert_connector_contract
from balt.writers.iceberg import write_iceberg

window = ExtractWindow(
    start=...,                 # e.g. Airflow data_interval_start
    end=...,                   # ...and data_interval_end
    partition_column="event_date",
)
connector = VendorCliConnector()
spec = connector.streams()[0]

# Optional pipeline guard: unique streams, schema conformance, zero-row validity.
assert_connector_contract(connector, window)

write_iceberg(
    spec,
    connector.extract(spec.name, window),
    table="demo.events",
    catalog_name="lakekeeper",          # same code: "uc", "glue", "lakekeeper"
    catalog_config={
        "type": "rest",
        "uri": "http://localhost:8181/catalog",
        "warehouse": "balt",
        "s3.vended-credentials-enabled": "true",
    },
)
```

The Iceberg writer streams unpartitioned appends straight from the
`pa.RecordBatchReader`, materializes partitioned/filtered overwrites, and never
writes Iceberg v2 equality deletes — so Unity Catalog, Glue Iceberg REST, and
Lakekeeper behave identically.

Delta:

```python
from balt.writers.delta import write_delta

write_delta(
    spec,
    connector.extract(spec.name, window),
    location="s3://lakehouse/events",
    predicate="event_date = DATE '2026-01-01'",  # optional; derived if omitted
    storage_options={
        "AWS_ACCESS_KEY_ID": "...",
        "AWS_SECRET_ACCESS_KEY": "...",
        "AWS_ENDPOINT": "https://s3.example.com",
        "AWS_REGION": "us-east-1",
        # delta-rs S3 locking, when your table needs it:
        "AWS_S3_LOCKING_PROVIDER": "s3:conditional-put",
        "dynamodbTableName": "delta-locks",
    },
)
```

Files:

```python
from balt.writers.files import write_csv, write_jsonl, write_parquet

# hive-partitioned from spec.partition_by unless partition_by=() is passed
write_parquet(spec, connector.extract(spec.name, window), "/out/events")
```

## Airflow on Kubernetes

The DAG only passes window bounds; all extraction happens inside the pod:

```python
from datetime import datetime

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

with DAG(
    dag_id="balt_load_vendor_events",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    KubernetesPodOperator(
        task_id="load_events",
        name="balt-load-events",
        image="registry.example.com/balt-loader:0.1.0",
        get_logs=True,
        env_vars={
            "BALT_WINDOW_START": "{{ data_interval_start.isoformat() }}",
            "BALT_WINDOW_END": "{{ data_interval_end.isoformat() }}",
            "BALT_TABLE": "demo.events",
            "LAKEKEEPER_URI": "http://lakekeeper.catalog.svc:8181/catalog",
        },
    )
```

Entrypoint inside the pod — the very same contract, no Airflow dependency:

```python
import os
from datetime import datetime

from balt import ExtractWindow
from balt.writers.iceberg import write_iceberg

window = ExtractWindow(
    start=datetime.fromisoformat(os.environ["BALT_WINDOW_START"]),
    end=datetime.fromisoformat(os.environ["BALT_WINDOW_END"]),
    partition_column="event_date",
)

connector = VendorCliConnector()
spec = connector.streams()[0]
write_iceberg(
    spec,
    connector.extract(spec.name, window),
    table=os.environ["BALT_TABLE"],
    catalog_name="lakekeeper",
    catalog_config={
        "type": "rest",
        "uri": os.environ["LAKEKEEPER_URI"],
        "warehouse": "balt",
        "s3.vended-credentials-enabled": "true",
    },
)
```

## Test your connector

```python
from balt.testing import assert_connector_contract

def test_connector_contract() -> None:
    counts = assert_connector_contract(connector, window)
    assert counts == {"events": 3}
```

`assert_connector_contract` checks non-empty unique streams, batch schema
conformance (`check_metadata=False`), and zero-row windows, and returns row
counts per stream. The four-case checklist for new connectors lives in
[AGENTS.md](AGENTS.md).

## Integration stack

```bash
docker compose -f compose.integration.yaml up -d
# ready once migrate + bootstrap + warehouse init completed:
until curl -fsS http://localhost:8181/management/v1/warehouse | grep -q '"name":"balt"'; do sleep 2; done
pytest -m integration
docker compose -f compose.integration.yaml down -v
```

Postgres 17 + Silo, an S3-compatible object store (MinIO fork) with bucket
init, + Lakekeeper (migrate → server → bootstrap → warehouse init).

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
