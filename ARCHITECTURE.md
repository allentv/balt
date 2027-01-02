# balt architecture

How the pieces fit together. The normative contract is [SPEC.md](SPEC.md); the
rules for contributing (and for AI agents) are in [AGENTS.md](AGENTS.md).

## Data flow

```mermaid
flowchart LR
    O["Orchestrator<br/>(Airflow KubernetesPodOperator)"] -->|"BALT_WINDOW_START / _END"| C["Connector.extract(stream, window)"]
    C -->|"Iterator[pa.RecordBatch]<br/>or __arrow_c_stream__"| R["as_batch_reader / to_table"]
    R --> WI["write_iceberg"]
    R --> WD["write_delta"]
    R --> WF["write_parquet /<br/>write_csv / write_jsonl"]
    WI --> I[("Iceberg REST<br/>Unity Catalog · Glue · Lakekeeper")]
    WD --> D[("Delta Lake<br/>S3 or local")]
    WF --> F[("Parquet · CSV · JSONL")]
```

- The **control contract** is three calls: `streams()` declares fixed-schema
  streams, `extract(stream, window)` pulls one bounded window, writers load the
  result. Connectors satisfy `balt.Connector` structurally — no base class, no
  registry, nothing destination-specific inside a connector.
- The **data plane** maps 1:1 onto the Arrow IPC streaming format: one Schema
  message followed by RecordBatches, produced either as a Python iterator or
  via the Arrow PyCapsule interface (`__arrow_c_stream__`) for zero-copy Rust
  extractors.
- **Windows** are half-open `[start, end)`, timezone-aware, and are the only
  source of extraction bounds — connectors never read wall-clock time, which is
  what makes Airflow retries and backfills reproducible.

Contract rules enforced by `StreamSpec` and `balt.testing`:

- every timestamp column is `tz="UTC"`; windows are timezone-aware with
  `end > start`;
- `write_mode="merge"` requires a non-empty `primary_key`;
- yielded batches match `spec.schema` exactly (`check_metadata=False`),
  including on zero-row windows;
- reruns of the same window converge for `overwrite_partition` and `merge`
  (copy-on-write, no Iceberg v2 equality deletes).

## A minimal CLI connector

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

The same pattern applies to HTTP or database connectors: whatever the source,
`extract` returns fixed-schema batches bounded by `window`, and `balt._cli`
keeps vendor-CLI specifics (call-time binary checks, scratch dirs, timeouts,
stderr on failure) out of the connector logic.

## The Postgres connector

`balt-etl[postgres]` ships the first real source connector, backed by psycopg 3.
The caller declares each stream explicitly — a fixed `StreamSpec` is never
introspected from the database — and binds it to one relation and one
timestamp column:

```python
from balt.contracts import StreamSpec
from balt.connectors.postgres import PostgresConnector, PostgresStream

spec = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,  # fixed pa.Schema, tz="UTC" timestamps
    write_mode="overwrite_partition",  # this stream's load pattern, declared not inferred
    primary_key=("id",),
    partition_by=("event_date",),
)
connector = PostgresConnector(
    dsn=None,  # falls back to the BALT_POSTGRES_DSN environment variable
    streams=(
        PostgresStream(spec=spec, relation="public.events", time_column="event_ts"),
    ),
)
```

`extract` composes `SELECT <declared columns> FROM <relation> WHERE <time
column> >= %s AND <time column> < %s ORDER BY <primary key>`, passes the
window bounds as query parameters (SPEC 3.3 — never interpolated, never
wall-clock), and streams rows through a server-side cursor in 10 000-row
batches, each pinned to the spec schema.

### Schema drift

The projection is spec-driven (SPEC 2.6–2.8), so source schema evolution
behaves predictably:

- **Column added to the source** — never read; the stream is unchanged.
- **Declared column dropped or renamed** — extraction raises an error naming
  the stream, column, and relation, with zero batches emitted. NULL-filling a
  missing column is forbidden: it would pass schema equality while corrupting
  data.
- **Column retyped** — representable values coerce to the declared Arrow
  type; unrepresentable values raise at batch construction.
- A declared nullable field absent from some *records* is a NULL value, not
  drift.

Every connector's test suite proves this as its fifth checklist case
(AGENTS.md).

## Writers

Every writer takes `(spec, result, ...)` and converts the `ExtractResult`
through the core contract helpers first (`as_batch_reader` / `to_table`), so
schema validation happens before anything is committed.

### Iceberg — `balt.writers.iceberg`

- Unpartitioned `append` streams straight from the `pa.RecordBatchReader` — no
  materialization.
- Partitioned appends and every `overwrite(...)` replacement materialize
  `pa.Table.from_batches(...)` first.
- `overwrite_partition` deletes exactly the partitions present in the load (or
  the rows matching an explicit `overwrite_filter`) and re-inserts —
  copy-on-write, **never Iceberg v2 equality deletes**, so Unity Catalog, Glue
  Iceberg REST, and Lakekeeper behave identically.
- `merge` is a copy-on-write upsert on `spec.primary_key`.
- A missing table is bootstrapped from `spec` (identity-partitioned from
  `spec.partition_by`).

```python
from balt.writers.iceberg import write_iceberg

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

Catalog configuration is data, not code — the same call targets Databricks
Unity Catalog (`/api/2.1/unity-catalog/iceberg-rest`), AWS Glue
(`{"type": "glue", "region": "us-east-1"}`), or any other pyiceberg catalog;
`PYICEBERG_CATALOG__<NAME>__<KEY>` environment variables work too.

Amazon S3 Tables works through the same REST path: the endpoint requires
SigV4-signed catalog requests, which pyiceberg's REST catalog performs when
the config enables it (`warehouse` is the table bucket's ARN):

```python
write_iceberg(
    spec,
    connector.extract(spec.name, window),
    table="demo.events",
    catalog_name="s3tables",
    catalog_config={
        "type": "rest",
        "uri": "https://s3tables.<region>.amazonaws.com/iceberg",
        "warehouse": "arn:aws:s3tables:<region>:<account>:bucket/<table-bucket>",
        "rest.sigv4-enabled": "true",
        "rest.signing-region": "<region>",
        "rest.signing-name": "s3tables",
    },
)
```

SigV4 signing runs through boto — install it alongside the iceberg extra
(`pip install "balt-etl[iceberg]" boto3`). Glue-cataloged S3 Tables buckets
need neither: `{"type": "glue", "region": "<region>"}` targets them directly.

### Delta — `balt.writers.delta`

Supports `append`, predicated partition overwrite (`predicate` is optional —
derived from the load's distinct partition values when omitted), and `merge` on
`spec.primary_key`. `storage_options` is forwarded verbatim to every delta-rs
call, including S3 endpoint and locking settings:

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

### Files — `balt.writers.files`

```python
from balt.writers.files import write_csv, write_jsonl, write_parquet

# hive-partitioned from spec.partition_by unless partition_by=() is passed
write_parquet(spec, connector.extract(spec.name, window), "/out/events")
```

All three formats go through pyarrow; an optional `filesystem`
(e.g. `pa.fs.S3FileSystem`) writes to object storage.

## Load patterns

There is no separate batch/incremental API: every load is one bounded window
plus one declared write mode, and the standard patterns are compositions of
those two primitives (SPEC §3–§4).

| Pattern | Window | Write mode | What the spec guarantees |
| --- | --- | --- | --- |
| Full refresh | covers the whole dataset | `overwrite_partition` on an unpartitioned stream | whole-table replacement; an empty load with an explicit predicate clears the matched rows (§4.4) |
| Interval batch | one orchestrator interval | `overwrite_partition` keyed on `partition_column` | retries and reruns converge (§4.1) |
| Backfill | historical windows replayed in any order | same mode as the interval batch | each window is idempotent, so replay order does not matter (§4.1) |
| Incremental append | non-overlapping intervals | `append` | at-least-once; a re-run may duplicate rows (§4.2) |
| Incremental upsert | non-overlapping intervals | `merge` keyed on `primary_key` | keys upserted; reruns converge (§4.1) |

### Knowing which modes a connector supports

The mode belongs to each **stream**, not to the connector, and it is
declared — never inferred:

- **Programmatically** — `connector.streams()` returns the `StreamSpec`s;
  read `spec.write_mode`, `spec.primary_key`, and `spec.partition_by` from
  them. Writers receive the spec itself (there is no mode argument), so this
  declaration is exactly what will run. A DAG should inspect it before
  scheduling.
- **In this document** — each connector section states which patterns its
  streams can express. The Postgres connector supports all five: it extracts
  any declared projection over any window, so the caller picks the mode when
  constructing the `StreamSpec`.
- **At construction** — the spec is also the enforcement point: `merge`
  without a `primary_key`, a `partition_by` column outside the schema, or a
  non-UTC timestamp raises `ValueError` before anything is extracted
  (SPEC 2.3–2.5, 1.3).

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
        image="ghcr.io/allentv/balt-loader:0.5.0",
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

The published image is `ghcr.io/allentv/balt-loader`, built by the `image`
workflow from the repo
[Dockerfile](https://github.com/allentv/balt/blob/main/Dockerfile): Python 3.13 (the
`requires-python` floor) with `balt-etl[all]` installed, non-root, entrypoint
`python /app/load.py`. Tags are `:X.Y.Z`, `:X.Y` and `:latest` from releases
and `:main` from the branch. Bake your entrypoint into a derivative:

```dockerfile
FROM ghcr.io/allentv/balt-loader:0.5.0
COPY load.py /app/load.py
```

or mount it at `/app/load.py` and run the published image directly — either
way the env contract above (`BALT_WINDOW_START`/`BALT_WINDOW_END`, target
config) is unchanged.

## Testing your connector

```python
from balt.testing import assert_connector_contract

def test_connector_contract() -> None:
    counts = assert_connector_contract(connector, window)
    assert counts == {"events": 3}
```

`assert_connector_contract` checks non-empty unique streams, batch schema
conformance (`check_metadata=False`), and zero-row windows, and returns row
counts per stream. The five-case checklist every connector test suite must
cover lives in [AGENTS.md](AGENTS.md).

## Integration stack

`integration.compose.yaml` runs what the unit tests cannot:

- **Postgres 17** — a source database and writer target for connector and
  writer tests, and Lakekeeper's metadata store;
- **Silo** (a maintained MinIO fork) — S3-compatible object store with bucket
  init, on a static IP so one endpoint works from both containers and the host;
- **Lakekeeper** — Iceberg REST catalog, started as migrate → server →
  bootstrap → warehouse init (the warehouse listing is the readiness signal);
- **Apache Polaris** — a second Iceberg REST catalog (in-memory metastore) so
  the Iceberg write and read paths are proven against more than one
  implementation; the tests bootstrap their own catalog via the management API;
- **MySQL 8.4** and **ClickHouse** — live relational destinations for the
  writer and source-connector roundtrips;
- **BigQuery emulator** ([goccy/bigquery-emulator](https://github.com/goccy/bigquery-emulator),
  project `balt_test` / dataset `balt` pre-seeded by the compose flags) —
  speaks the BigQuery REST API so `write_bigquery`'s Parquet load jobs, DML
  (`DELETE`, `MERGE`, `TRUNCATE`) and `BigQueryConnector` extraction run live
  with no GCP credentials. One fidelity gap is pinned as a strict xfail in
  `tests/test_integration_bigquery.py`: loads to a `table$YYYYMMDD` partition
  decorator land in a literal side-table instead of the target's partition, so
  that one write branch stays unit-tested only.

The integration tests map onto it one-to-one: a Postgres extraction roundtrip
and live `write_postgres` load, file writers, Delta
append/partition-overwrite/merge on S3, Iceberg
append/partition-overwrite/merge plus `IcebergConnector` extraction on both
catalogs, MySQL/ClickHouse writer + connector roundtrips, and BigQuery
append/merge/predicated/partition roundtrips plus `BigQueryConnector`
extraction. Commands are in
the [README](README.md#integration-stack); `mise run integration` wraps them.

Snowflake is the one live suite outside the stack — no compose service can
host a real account. `tests/test_integration_snowflake.py` writes and reads
an actual Snowflake database, locally only when `BALT_SNOWFLAKE_*` is
exported (`mise run integration-snowflake`), in CI only through the manually
dispatched, secrets-gated `.github/workflows/snowflake.yml`; everywhere else
it skips.

## Releasing

Releases are cut through GitHub's **Releases UI**: publishing a release with
a new `vX.Y.Z` tag is the canonical way to mint a version. (A plain
`git tag` + push fires the same event — the UI flow is simply the
documented one.)

One-time setup: create a PyPI account (2FA required) and register a trusted
publisher for this repository — workflow `release.yml`, environment `pypi`.
The first successful publish claims the `balt-etl` project name.

Each release:

1. Bump `version` in `pyproject.toml` (and the SPEC designation in
   [SPEC.md](SPEC.md) when the contract changed) and push it to `main`.
2. GitHub → **Releases → Draft a new release** → create tag `vX.Y.Z`
   targeting `main` → publish. Creating the tag fires
   [release.yml](https://github.com/allentv/balt/blob/main/.github/workflows/release.yml), which re-runs the check
   gate, refuses a tag that disagrees with `project.version`, builds and
   smoke-installs the artifacts, and publishes to PyPI through trusted
   publishing — no stored credentials.
3. Never move or re-push a tag after a successful publish; ship a new patch
   version instead.

The release notes are for humans; the tag is what guarantees the published
bytes match the checked commit.
