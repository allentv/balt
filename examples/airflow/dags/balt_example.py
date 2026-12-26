"""Airflow DAG: extract a balt stream per schedule interval, then hand the
batches to a separate writer task.

Install
-------
    pip install apache-airflow "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN (see examples/README.md for the compose
                        stack and the one-time seed SQL)

Run
---
    airflow db migrate   # once
    AIRFLOW__CORE__DAGS_FOLDER=$PWD/examples/airflow/dags \
        airflow dags test balt_postgres_daily 2026-01-01

The ExtractWindow is built from the run's data_interval_start /
data_interval_end — never wall-clock time — so retries and backfills replay
exactly the same bounds (the KubernetesPodOperator pattern in ARCHITECTURE.md
passes the same two bounds as env vars).

Airflow is imported only in this file; extract and write are ordinary functions
around the balt contract, so the same pipeline runs from Prefect, Dagster, or
plain Python (see the sibling examples).
"""

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from airflow.decorators import dag, task
from airflow.models.dagrun import DagRun

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.writers.files import write_parquet

UTC = timezone.utc

# Local-filesystem scratch space: intermediate Arrow IPC file per interval,
# partitioned Parquet output. Point write_parquet(..., filesystem=...) at object
# storage when tasks do not share a disk.
INTERMEDIATE_DIR = Path("/tmp/balt-example")
OUTPUT_DIR = Path("/tmp/balt-example/events")


SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)


def _stream_spec() -> StreamSpec:
    return StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",))


def _connector() -> PostgresConnector:
    return PostgresConnector(
        streams=(
            PostgresStream(
                spec=_stream_spec(), relation="balt_data.events", time_column="event_ts"
            ),
        )
    )


@task
def extract_events(dag_run: DagRun) -> str:
    """Extract the DAG run's data interval; return the intermediate file path."""
    window = ExtractWindow(
        start=dag_run.data_interval_start,
        end=dag_run.data_interval_end,
        partition_column="event_date",
    )
    connector = _connector()
    spec = connector.streams()[0]
    INTERMEDIATE_DIR.mkdir(parents=True, exist_ok=True)
    path = INTERMEDIATE_DIR / f"events_{window.start:%Y%m%dT%H%M%S}.arrow"
    reader = as_batch_reader(spec, connector.extract(spec.name, window))
    try:
        with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_stream(sink, spec.schema) as out:
            for batch in reader:
                out.write_batch(batch)
    finally:
        reader.close()
    print(f"extracted {spec.name!r} for [{window.start}, {window.end}) -> {path}")
    return str(path)


@task
def write_events(intermediate: str) -> str:
    """Load the extracted batches with the balt writer layer.

    Swap write_parquet for balt.writers.iceberg.write_iceberg
    (pip install "balt-etl[iceberg]") or balt.writers.delta.write_delta
    (pip install "balt-etl[delta]") — same spec, same batches.
    """
    spec = _stream_spec()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(intermediate, "rb") as source:
        write_parquet(spec, pa.ipc.open_stream(source), OUTPUT_DIR)
    print(f"wrote partitioned Parquet under {OUTPUT_DIR}")
    return str(OUTPUT_DIR)


@dag(
    dag_id="balt_postgres_daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    tags=["balt", "example"],
)
def balt_postgres_daily() -> None:
    write_events(extract_events())


# Airflow discovers the module-level DAG object.
example_dag = balt_postgres_daily()
