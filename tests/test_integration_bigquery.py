"""Live BigQuery tests against the goccy/bigquery-emulator compose service.

The emulator speaks the BigQuery REST API on localhost:9050 with project
``balt_test`` and dataset ``balt`` pre-seeded by the compose flags. The SDK
client is pointed at it with ``AnonymousCredentials`` + ``ClientOptions``:
the writer's ``_client`` seam is monkeypatched, the connector gets an explicit
``client_factory`` — production code is untouched.

One emulator gap is pinned xfail: loads to a ``table$YYYYMMDD`` partition
decorator create a literal side-table instead of writing the target table's
partition, so the day-decorator branch of ``overwrite_partition`` cannot run
live here (its two DML siblings — predicated DELETE and non-day partition
DELETE — are covered below).
"""

from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any
from uuid import uuid4

import google.cloud.bigquery as bq
import pyarrow as pa
import pytest
from google.api_core.client_options import ClientOptions
from google.auth.credentials import AnonymousCredentials

import balt.writers.bigquery as bigquery_writer
from balt.connectors.bigquery import BigQueryConnector, BigQueryStream
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

pytestmark = pytest.mark.integration

# One endpoint for both vantage points; compose seeds project + dataset.
BQ_ENDPOINT = "http://localhost:9050"
BQ_PROJECT = "balt_test"
BQ_DATASET = "balt"

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("region", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("payload", pa.string()),
    ]
)

DAY1 = date(2026, 1, 1)
DAY2 = date(2026, 1, 2)

# Extraction window: [2026-01-01 00:00, 2026-01-02 00:00). In: ids 1, 2, 4
# (id 4 at 14:30 is inside); out: id 3, on the next day.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
)


def _row(id_: int, region: str, day: date, hour: int, payload: str) -> dict[str, Any]:
    return {
        "id": id_,
        "region": region,
        "event_date": day,
        "event_ts": datetime(day.year, day.month, day.day, hour, 30, tzinfo=UTC),
        "payload": payload,
    }


def _emulator_client(project: str | None, location: str | None) -> bq.Client:
    """ADC-free SDK client wired to the compose emulator."""
    return bq.Client(
        project=project or BQ_PROJECT,
        location=location,
        client_options=ClientOptions(api_endpoint=BQ_ENDPOINT),
        credentials=AnonymousCredentials(),
    )


def _write(
    spec: StreamSpec, rows: list[dict[str, Any]], table: str, predicate: str | None = None
) -> None:
    batch = pa.RecordBatch.from_pydict(
        {name: [row[name] for row in rows] for name in SCHEMA.names}, schema=SCHEMA
    )
    bigquery_writer.write_bigquery(spec, iter([batch]), table=table, predicate=predicate)


def _read(table: str) -> list[tuple[Any, ...]]:
    client = _emulator_client(None, None)
    rows = client.query(
        f"SELECT id, region, event_date, event_ts, payload FROM `{table}` ORDER BY id"
    ).result()
    return [tuple(row) for row in rows]


@pytest.fixture(autouse=True)
def _point_at_emulator(monkeypatch: pytest.MonkeyPatch) -> None:
    """Route the writer's lazy client seam at the emulator; drop env overrides."""
    monkeypatch.delenv("BALT_BIGQUERY_PROJECT", raising=False)
    monkeypatch.delenv("BALT_BIGQUERY_LOCATION", raising=False)
    monkeypatch.setattr(bigquery_writer, "_client", _emulator_client)


@pytest.fixture()
def bq_table() -> Iterator[Callable[[], str]]:
    """Yield a unique ``dataset.table`` namer; sweep every ``it_`` table after."""

    def _new() -> str:
        return f"{BQ_DATASET}.it_{uuid4().hex[:12]}"

    yield _new
    client = _emulator_client(None, None)
    for table in client.list_tables(BQ_DATASET):
        if table.table_id.startswith("it_"):
            client.delete_table(f"{BQ_DATASET}.{table.table_id}", not_found_ok=True)


def test_bigquery_append_roundtrip_and_connector_extraction(
    bq_table: Callable[[], str],
) -> None:
    """Append load roundtrips values (incl. UTC timestamps), then the shipped connector extracts live."""
    table = bq_table()
    spec = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
    _write(
        spec,
        [
            _row(1, "eu", DAY1, 10, "one"),
            _row(2, "us", DAY1, 11, "two"),
            _row(3, "eu", DAY2, 10, "three"),
            _row(4, "us", DAY1, 13, "four"),
        ],
        table,
    )

    rows = _read(table)
    assert [(row[0], row[4]) for row in rows] == [
        (1, "one"),
        (2, "two"),
        (3, "three"),
        (4, "four"),
    ]
    assert rows[0][1:] == ("eu", DAY1, datetime(2026, 1, 1, 10, 30, tzinfo=UTC), "one")

    connector_spec = StreamSpec(
        name="events", schema=SCHEMA, primary_key=("id",), partition_by=("event_date",)
    )
    connector = BigQueryConnector(
        BQ_PROJECT,
        streams=(BigQueryStream(spec=connector_spec, table=table, time_column="event_ts"),),
        client_factory=_emulator_client,
    )
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}  # id 3 is on the next day

    # idempotent rerun of the exact same window
    rerun = [batch.to_pydict() for batch in connector.extract("events", WINDOW)]
    assert rerun == [batch.to_pydict() for batch in connector.extract("events", WINDOW)]

    # zero-row window yields a valid zero-row stream
    empty = ExtractWindow(
        start=datetime(2027, 1, 1, tzinfo=UTC),
        end=datetime(2027, 1, 2, tzinfo=UTC),
    )
    assert assert_connector_contract(connector, empty) == {"events": 0}


def test_bigquery_merge_roundtrip(bq_table: Callable[[], str]) -> None:
    """Staging WRITE_TRUNCATE load + MERGE DML upserts on the primary key; staging is dropped."""
    table = bq_table()
    spec = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))
    _write(
        spec,
        [_row(1, "eu", DAY1, 10, "one"), _row(2, "us", DAY1, 11, "two"), _row(3, "eu", DAY2, 10, "three")],
        table,
    )
    _write(spec, [_row(1, "eu", DAY1, 10, "one-updated"), _row(4, "us", DAY2, 11, "four")], table)

    merged = {row[0]: row[4] for row in _read(table)}
    assert merged == {1: "one-updated", 2: "two", 3: "three", 4: "four"}

    # idempotent rerun of the same load
    _write(spec, [_row(1, "eu", DAY1, 10, "one-updated"), _row(4, "us", DAY2, 11, "four")], table)
    assert {row[0]: row[4] for row in _read(table)} == merged

    staging = table.split(".", 1)[1] + "__balt_staging"
    assert not any(t.table_id == staging for t in _emulator_client(None, None).list_tables(BQ_DATASET))


def test_bigquery_predicated_overwrite_roundtrip(bq_table: Callable[[], str]) -> None:
    """Predicate DELETE + append replaces only the named day; rerun is idempotent."""
    table = bq_table()
    append_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    _write(
        append_spec,
        [_row(1, "eu", DAY1, 10, "one"), _row(2, "us", DAY2, 10, "two"), _row(3, "eu", DAY1, 11, "three")],
        table,
    )

    _write(overwrite_spec, [_row(4, "eu", DAY1, 12, "four")], table, predicate="event_date = '2026-01-01'")
    rows = [(row[0], row[4]) for row in _read(table)]
    assert rows == [(2, "two"), (4, "four")]  # day-02 untouched, day-01 replaced

    # idempotent rerun of the same window/load
    _write(overwrite_spec, [_row(4, "eu", DAY1, 12, "four")], table, predicate="event_date = '2026-01-01'")
    assert [(row[0], row[4]) for row in _read(table)] == rows


def test_bigquery_region_partition_overwrite_roundtrip(bq_table: Callable[[], str]) -> None:
    """Non-day partition column falls back to partition DELETE + append; other regions survive."""
    table = bq_table()
    append_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
    region_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("region",)
    )
    _write(append_spec, [_row(1, "eu", DAY1, 10, "one"), _row(2, "us", DAY1, 11, "two")], table)

    _write(region_spec, [_row(3, "eu", DAY1, 12, "three"), _row(4, "eu", DAY2, 12, "four")], table)
    rows = [(row[0], row[4]) for row in _read(table)]
    assert rows == [(2, "two"), (3, "three"), (4, "four")]  # eu replaced, us untouched

    # idempotent rerun of the same load
    _write(region_spec, [_row(3, "eu", DAY1, 12, "three"), _row(4, "eu", DAY2, 12, "four")], table)
    assert [(row[0], row[4]) for row in _read(table)] == rows


def test_bigquery_unpartitioned_overwrite_roundtrip(bq_table: Callable[[], str]) -> None:
    """Unpartitioned overwrite truncates whole-table, and a zero-row load runs TRUNCATE DML."""
    table = bq_table()
    spec = StreamSpec(name="events", schema=SCHEMA, write_mode="overwrite_partition")
    _write(
        spec,
        [_row(1, "eu", DAY1, 10, "one"), _row(2, "us", DAY1, 11, "two"), _row(3, "eu", DAY2, 10, "three")],
        table,
    )
    assert [row[0] for row in _read(table)] == [1, 2, 3]

    _write(spec, [_row(4, "us", DAY2, 11, "four")], table)
    assert [(row[0], row[4]) for row in _read(table)] == [(4, "four")]

    # zero-row overwrite: WRITE_TRUNCATE cannot name partitions, so the writer
    # runs a DML TRUNCATE (Decision 6) and unrelated partitions must not survive
    # a whole-table overwrite either.
    _write(spec, [], table)
    assert _read(table) == []


@pytest.mark.xfail(
    strict=True,
    reason=(
        "goccy/bigquery-emulator 0.8.1 routes `table$YYYYMMDD` loads to a literal "
        "side-table instead of writing the target's partition (real BigQuery "
        "replaces the partition). Flip to a plain assertion when the emulator "
        "gains partition-decorator load support."
    ),
)
def test_bigquery_day_partition_decorator_overwrite(bq_table: Callable[[], str]) -> None:
    """Day-partitioned overwrite replaces the written day and leaves other days intact."""
    table = bq_table()
    spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    _write(spec, [_row(1, "eu", DAY1, 10, "one"), _row(2, "us", DAY2, 10, "two")], table)
    _write(spec, [_row(1, "eu", DAY1, 10, "one-updated")], table)

    assert [(row[0], row[4]) for row in _read(table)] == [(1, "one-updated"), (2, "two")]
