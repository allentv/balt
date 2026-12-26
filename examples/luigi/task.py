"""Luigi pipeline: the same balt window extract as two chained tasks.

Install
-------
    pip install luigi "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN (see examples/README.md for the compose
                        stack and the one-time seed SQL)

Run
---
    python examples/luigi/task.py    # local scheduler, fixed window

The window is a task parameter with fixed illustrative defaults — never
wall-clock time — so a rerun extracts the same bounds; construct
WriteEvents(start=..., end=...) with explicit ISO-8601 strings when you
schedule it for real. Luigi is imported only in this file; extract and write
are ordinary functions around the balt contract. __main__ runs the two-task
dependency graph (ExtractEvents -> WriteEvents) on Luigi's local scheduler, so
the demo needs no daemon or central server.
"""

from datetime import datetime, timezone
from pathlib import Path

import luigi
import pyarrow as pa

from balt import ExtractWindow, StreamSpec, as_batch_reader
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.writers.files import write_parquet

UTC = timezone.utc

# Fixed illustrative window: [2026-01-01 10:00, 12:00) UTC. These are only
# the task-parameter defaults; pass explicit ISO-8601 bounds per run.
WINDOW_START = datetime(2026, 1, 1, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 1, 1, 12, tzinfo=UTC)

# Local-filesystem scratch space: intermediate Arrow IPC file, partitioned
# Parquet output (see examples/README.md).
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


def _window(start: str, end: str) -> ExtractWindow:
    """Parse the ISO-8601 task parameters into the balt window."""
    return ExtractWindow(
        start=datetime.fromisoformat(start),
        end=datetime.fromisoformat(end),
        partition_column="event_date",
    )


class ExtractEvents(luigi.Task):
    """Extract one bounded window; write an intermediate Arrow IPC file."""

    start = luigi.Parameter(default=WINDOW_START.isoformat(), description="window start (ISO-8601)")
    end = luigi.Parameter(default=WINDOW_END.isoformat(), description="window end (ISO-8601)")

    def output(self) -> luigi.LocalTarget:
        start = datetime.fromisoformat(self.start)
        name = f"events_{start:%Y%m%dT%H%M%S}.arrow"
        return luigi.LocalTarget(str(INTERMEDIATE_DIR / name))

    def run(self) -> None:
        window = _window(self.start, self.end)
        connector = _connector()
        spec = connector.streams()[0]
        target = self.output()
        reader = as_batch_reader(spec, connector.extract(spec.name, window))
        try:
            # temporary_path() writes to a temp file and moves it into place on
            # success, so a killed task never leaves a half-written target.
            with target.temporary_path() as tmp:
                with pa.OSFile(tmp, "wb") as sink, pa.ipc.new_stream(sink, spec.schema) as out:
                    for batch in reader:
                        out.write_batch(batch)
        finally:
            reader.close()
        print(f"extracted {spec.name!r} for [{window.start}, {window.end}) -> {target.path}")


class WriteEvents(luigi.Task):
    """Load the extracted batches with the balt writer layer.

    Swap write_parquet for balt.writers.iceberg.write_iceberg
    (pip install "balt-etl[iceberg]") or balt.writers.delta.write_delta
    (pip install "balt-etl[delta]") — same spec, same batches.
    """

    start = luigi.Parameter(default=WINDOW_START.isoformat(), description="window start (ISO-8601)")
    end = luigi.Parameter(default=WINDOW_END.isoformat(), description="window end (ISO-8601)")

    def requires(self) -> ExtractEvents:
        return ExtractEvents(start=self.start, end=self.end)

    def output(self) -> luigi.LocalTarget:
        # write_parquet produces a directory of hive partitions; Luigi tracks
        # completion through this marker file instead.
        return luigi.LocalTarget(str(OUTPUT_DIR / "_SUCCESS"))

    def run(self) -> None:
        intermediate = self.requires().output().path
        spec = _stream_spec()
        with pa.OSFile(intermediate, "rb") as source:
            write_parquet(spec, pa.ipc.open_stream(source), OUTPUT_DIR)
        with self.output().temporary_path() as tmp:
            Path(tmp).write_text(f"window [{self.start}, {self.end})\n")
        print(f"wrote partitioned Parquet under {OUTPUT_DIR}")


if __name__ == "__main__":
    luigi.build([WriteEvents()], local_scheduler=True)
