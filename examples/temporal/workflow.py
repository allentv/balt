"""Temporal workflow + activity: deterministic orchestration around one I/O step.

Install
-------
    pip install temporalio "balt-etl[postgres]"

Environment
-----------
    BALT_POSTGRES_DSN   Postgres DSN (see examples/README.md for the compose
                        stack and the one-time seed SQL)

Prerequisites
-------------
    temporal server start-dev   # local Temporal dev server on localhost:7233
                                # (Temporal CLI: https://docs.temporal.io/cli)

Run
---
    python examples/temporal/workflow.py
    # starts a worker on the example task queue, runs one workflow over the
    # fixed illustrative window, and prints its result

The split is the point. The Workflow only schedules: it receives the window as
ISO-8601 *strings* (workflow input — e.g. bounds a schedule derived), must
never do I/O, and must never call datetime.now(), because replay has to stay
deterministic. The Activity does all the work: it parses the strings into an
ExtractWindow, extracts, and writes. Activity retries are safe — every attempt
gets the same inputs, re-extracts the same bounds, and converges on the same
output the way a balt overwrite_partition load does (see ARCHITECTURE.md).
temporalio is imported only in this file.
"""

import asyncio
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.worker import Worker

# Loading the workflow re-imports this module inside Temporal's sandbox; pass
# the I/O dependencies straight through — only the activity side uses them.
with workflow.unsafe.imports_passed_through():
    import pyarrow as pa

    from balt import ExtractWindow, StreamSpec, as_batch_reader
    from balt.connectors.postgres import PostgresConnector, PostgresStream
    from balt.writers.files import write_parquet

UTC = timezone.utc

# Fixed illustrative window: [2026-01-01 10:00, 12:00) UTC, handed to the
# workflow as ISO-8601 strings (the workflow itself never sees a datetime).
WINDOW_START = datetime(2026, 1, 1, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 1, 1, 12, tzinfo=UTC)

# Local-filesystem scratch space: partitioned Parquet output (see
# examples/README.md), plus the task queue worker and client share.
OUTPUT_DIR = Path("/tmp/balt-example/events")
TASK_QUEUE = "balt-examples"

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


@activity.defn
def extract_and_write(start: str, end: str) -> str:
    """Build the window from the ISO-8601 inputs, extract, and write Parquet.

    A synchronous activity: Temporal runs it on the worker's thread pool, so
    the blocking extract/write never stalls the event loop.
    """
    window = ExtractWindow(
        start=datetime.fromisoformat(start),
        end=datetime.fromisoformat(end),
        partition_column="event_date",
    )
    connector = _connector()
    spec = connector.streams()[0]
    # Retry-safe: every attempt re-extracts the same bounds and rewrites the
    # same output location from scratch — the flat-file twin of the spec's
    # default overwrite_partition write mode, where a repeated windowed load
    # converges instead of doubling rows.
    shutil.rmtree(OUTPUT_DIR, ignore_errors=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    reader = as_batch_reader(spec, connector.extract(spec.name, window))
    try:
        write_parquet(spec, reader, OUTPUT_DIR)
    finally:
        reader.close()
    print(f"extracted {spec.name!r} for [{window.start}, {window.end}) -> {OUTPUT_DIR}")
    return str(OUTPUT_DIR)


@workflow.defn
class BaltPostgresDailyWorkflow:
    """Extract one scheduled window, delegating every side effect."""

    @workflow.run
    async def run(self, start: str, end: str) -> str:
        # Deterministic by construction: the bounds arrive as workflow inputs,
        # so this method needs no I/O and no clock (never datetime.now()) —
        # replay always sees the same two strings.
        return await workflow.execute_activity(
            extract_and_write,
            args=[start, end],
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )


async def main() -> None:
    client = await Client.connect("localhost:7233")
    async with Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[BaltPostgresDailyWorkflow],
        activities=[extract_and_write],
    ):
        result = await client.execute_workflow(
            BaltPostgresDailyWorkflow.run,
            args=[WINDOW_START.isoformat(), WINDOW_END.isoformat()],
            id="balt-postgres-daily",
            task_queue=TASK_QUEUE,
        )
        print(f"workflow finished: {result}")


if __name__ == "__main__":
    asyncio.run(main())
