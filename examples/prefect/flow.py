"""Prefect flow: the same balt pipeline as a parameterized flow.

Install
-------
    pip install prefect "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN (see examples/README.md for the compose
                        stack and the one-time seed SQL)

Run
---
    python examples/prefect/flow.py
    # window is a flow parameter:
    #   python examples/prefect/flow.py   (defaults: fixed illustrative window)

The window is a flow parameter (defaults are fixed, never wall-clock time), so
a scheduled flow run, a backfill, or an ad-hoc invocation all pick their bounds
explicitly. Prefect is imported only in this file — the extract and write tasks
are plain functions around the balt contract.
"""

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from prefect import flow, task

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.writers.files import write_parquet

UTC = timezone.utc

# Fixed illustrative defaults: [2026-01-01 10:00, 12:00) UTC.
WINDOW_START = datetime(2026, 1, 1, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 1, 1, 12, tzinfo=UTC)

# Local-filesystem scratch space (pass output_dir=... to relocate the output).
INTERMEDIATE_DIR = "/tmp/balt-example"
OUTPUT_DIR = "/tmp/balt-example/events"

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
def extract_events(start: datetime, end: datetime) -> str:
    """Extract one bounded window; return the intermediate Arrow IPC path."""
    window = ExtractWindow(start=start, end=end, partition_column="event_date")
    connector = _connector()
    spec = connector.streams()[0]
    scratch = Path(INTERMEDIATE_DIR)
    scratch.mkdir(parents=True, exist_ok=True)
    path = scratch / f"events_{window.start:%Y%m%dT%H%M%S}.arrow"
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
def write_events(intermediate: str, output_dir: str) -> str:
    """Load the extracted batches with the balt writer layer.

    Swap write_parquet for balt.writers.iceberg.write_iceberg
    (pip install "balt-etl[iceberg]") or balt.writers.delta.write_delta
    (pip install "balt-etl[delta]") — same spec, same batches.
    """
    spec = _stream_spec()
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(intermediate, "rb") as source:
        write_parquet(spec, pa.ipc.open_stream(source), out)
    print(f"wrote partitioned Parquet under {out}")
    return str(out)


@flow(log_prints=True)
def balt_postgres_daily(
    start: datetime = WINDOW_START,
    end: datetime = WINDOW_END,
    output_dir: str = OUTPUT_DIR,
) -> None:
    intermediate = extract_events(start, end)
    write_events(intermediate, output_dir)


if __name__ == "__main__":
    balt_postgres_daily()
