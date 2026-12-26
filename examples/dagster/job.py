"""Dagster job: the same balt pipeline as an extract op wired into a writer op.

Install
-------
    pip install dagster "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN (see examples/README.md for the compose
                        stack and the one-time seed SQL)

Run
---
    dagster job execute -f examples/dagster/job.py -j balt_postgres_daily

The window is fixed at the top of the file (never wall-clock time), so every
job run extracts the same bounds; swap WINDOW_START / WINDOW_END for run
config when you schedule it. Dagster is imported only in this file — the ops
are plain functions around the balt contract.
"""

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from dagster import job, op

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.writers.files import write_parquet

UTC = timezone.utc

# Fixed illustrative window: [2026-01-01 10:00, 12:00) UTC.
WINDOW_START = datetime(2026, 1, 1, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 1, 1, 12, tzinfo=UTC)

# Local-filesystem scratch space: intermediate Arrow IPC file, partitioned
# Parquet output.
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


@op
def extract_events() -> str:
    """Extract one bounded window; return the intermediate Arrow IPC path."""
    window = ExtractWindow(
        start=WINDOW_START, end=WINDOW_END, partition_column="event_date"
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


@op
def write_events(intermediate: str) -> None:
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


@job
def balt_postgres_daily() -> None:
    write_events(extract_events())
