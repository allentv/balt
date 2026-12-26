"""Plain-Python baseline: one bounded window, one connector, one local Parquet file.

No orchestrator is involved — this is the exact pipeline the Airflow, Prefect,
and Dagster examples wrap in tasks.

Install
-------
    pip install "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN, e.g. against the local integration stack:

        export BALT_POSTGRES_DSN="host=localhost port=5432 user=postgres \
            password=postgres dbname=postgres"

What it needs (no cloud account)
--------------------------------
    docker compose -f compose.integration.yaml up -d
    # seed the demo table once — the SQL is in examples/README.md

Run
---
    python examples/plain_python.py          # writes events.parquet (cwd)

Lakehouse sinks: pip install "balt-etl[iceberg]" (pyiceberg) or
"balt-etl[delta]" (delta-rs), then swap the ParquetWriter block for
balt.writers.iceberg.write_iceberg / balt.writers.delta.write_delta — the
connector, window, and reader code stays exactly the same. The in-repo flat-file
shortcut is balt.writers.files.write_parquet.
"""

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from balt import Connector, ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.postgres import PostgresConnector, PostgresStream

UTC = timezone.utc

# Fixed illustrative window [2026-01-01 10:00, 12:00) UTC — never wall-clock
# time, so reruns and backfills extract the same rows. The compose-stack seed
# data (examples/README.md) has three rows inside it and one just outside.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

OUTPUT = Path("events.parquet")


def build_connector() -> PostgresConnector:
    """Declare the one stream: fixed schema, relation, and window column."""
    spec = StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",))
    return PostgresConnector(
        streams=(
            PostgresStream(spec=spec, relation="balt_data.events", time_column="event_ts"),
        )
    )


def run(connector: Connector, window: ExtractWindow, output: Path) -> int:
    """Extract one window and stream its batches to a local Parquet file.

    Returns the number of rows written.
    """
    spec = connector.streams()[0]
    reader = as_batch_reader(spec, connector.extract(spec.name, window))
    rows = 0
    try:
        with pq.ParquetWriter(str(output), spec.schema) as writer:
            for batch in reader:
                writer.write_batch(batch)
                rows += batch.num_rows
    finally:
        reader.close()
    print(f"wrote {rows} rows from {spec.name!r} to {output}")
    return rows


if __name__ == "__main__":
    run(build_connector(), WINDOW, OUTPUT)
