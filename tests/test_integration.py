"""Integration tests against compose.integration.yaml.

Stack under test: Postgres 17 (source), Silo (S3-compatible object store with
bucket init), Lakekeeper (Iceberg REST: migrate, server, bootstrap, warehouse).

    docker compose -f compose.integration.yaml up -d
    # ready once the "balt" warehouse exists (migrate + bootstrap + init done):
    until curl -fsS localhost:8181/management/v1/warehouse | grep -q balt; do sleep 2; done
    pytest -m integration
"""

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.request import urlopen

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet
import pytest

from balt import ExtractResult, ExtractWindow, StreamSpec
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.testing import assert_connector_contract
from balt.writers.files import write_csv, write_jsonl, write_parquet

pytestmark = pytest.mark.integration

# Off AWS, every Rust AWS-SDK client that builds a region/credential chain probes
# the EC2 instance-metadata endpoint (169.254.169.254) and burns a 1s connect
# timeout per attempt — that alone cost the delta test ~35s. Disable it globally
# for the test process (honored by aws-config and botocore alike).
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")

UTC = timezone.utc

# One endpoint for every vantage point (see compose.integration.yaml).
S3_ENDPOINT = "http://172.30.50.10:9000"
S3_BUCKET_URI = "s3://balt"
LAKEKEEPER_CATALOG = "http://localhost:8181/catalog"
LAKEKEEPER_MGMT = "http://localhost:8181/management/v1"
PG_CONNECTION = "host=localhost port=5432 user=postgres password=postgres dbname=postgres"

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("payload", pa.string()),
    ]
)

# Narrow window used against the Postgres source: row 4 (13:00) is outside.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)
# Wide window used by the in-memory writer fixtures: covers both partition days.
WIDE_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
    partition_column="event_date",
)

Row = tuple[int, str, str, str]  # (id, event_date, ts, payload)


def _table(rows: list[Row]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array([r[0] for r in rows], type=pa.int64()),
            "event_date": pa.array([date.fromisoformat(r[1]) for r in rows], type=pa.date32()),
            "event_ts": pa.array(
                [datetime.fromisoformat(r[2].replace("Z", "+00:00")) for r in rows],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "payload": pa.array([r[3] for r in rows], type=pa.string()),
        },
        schema=SCHEMA,
    )


class _RowsConnector:
    """In-memory connector driving the writers against the compose stack."""

    name = "rows"

    def __init__(self, rows: list[Row]) -> None:
        self._rows = rows

    def streams(self) -> tuple[StreamSpec, ...]:
        return (
            StreamSpec(
                name="events",
                schema=SCHEMA,
                write_mode="overwrite_partition",
                partition_by=("event_date",),
            ),
        )

    def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
        if stream != "events":
            raise KeyError(f"unknown stream {stream!r}")
        rows = [
            row
            for row in self._rows
            if window.start
            <= datetime.fromisoformat(row[2].replace("Z", "+00:00"))
            < window.end
        ]
        batches: list[pa.RecordBatch] = _table(rows).to_batches()
        return iter(batches)


SEED_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:15:00Z", "one"),
    (2, "2026-01-01", "2026-01-01T11:00:00Z", "two"),
    (3, "2026-01-02", "2026-01-02T10:00:00Z", "three"),
]
DAY1_RELOAD_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:30:00Z", "one-updated"),
    (4, "2026-01-01", "2026-01-01T11:30:00Z", "four"),
]
MERGE_ROWS: list[Row] = [
    (1, "2026-01-01", "2026-01-01T10:45:00Z", "one-merged"),
    (5, "2026-01-01", "2026-01-01T11:45:00Z", "five"),
]

STORAGE_OPTIONS: dict[str, str] = {
    "AWS_ACCESS_KEY_ID": "balt-admin",
    "AWS_SECRET_ACCESS_KEY": "balt-secret-password",
    "AWS_ENDPOINT": S3_ENDPOINT,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    # S3 locking: conditional-put needs no DynamoDB table; delta-rs also
    # accepts {"AWS_S3_LOCKING_PROVIDER": "dynamodb", "dynamodbTableName": ...}
    "AWS_S3_LOCKING_PROVIDER": "s3:conditional-put",
    "AWS_EC2_METADATA_DISABLED": "true",
}


def _reset_s3_prefix(prefix: str) -> None:
    """Delete leftover objects so reruns against the compose stack start clean."""
    fs = pa.fs.S3FileSystem(
        access_key="balt-admin",
        secret_key="balt-secret-password",
        endpoint_override="172.30.50.10:9000",
        region="us-east-1",
        scheme="http",
    )
    try:
        fs.delete_dir(prefix)
    except FileNotFoundError:
        pass  # fresh bucket: nothing to reset


def _delta_rows(location: str) -> list[dict[str, Any]]:
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    table = DeltaTable(location, storage_options=STORAGE_OPTIONS).to_pyarrow_dataset().to_table()
    return sorted(table.to_pylist(), key=lambda row: row["id"])


def test_postgres_source_contract_and_parquet_roundtrip(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"ATTACH '{PG_CONNECTION}' AS src (TYPE postgres)")
    con.execute("CREATE SCHEMA IF NOT EXISTS src.balt_data")
    con.execute(
        """
        CREATE OR REPLACE TABLE src.balt_data.events AS
        SELECT * FROM (VALUES
            (1, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 10:15:00+00', 'alpha'),
            (2, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 10:45:00+00', 'beta'),
            (3, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 11:30:00+00', 'gamma'),
            (4, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 13:00:00+00', 'outside-window')
        ) AS t(id, event_date, event_ts, payload)
        """
    )

    class _PostgresEvents:
        name = "postgres-events"

        def streams(self) -> tuple[StreamSpec, ...]:
            return (
                StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",)),
            )

        def extract(self, stream: str, window: ExtractWindow) -> ExtractResult:
            if stream != "events":
                raise KeyError(f"unknown stream {stream!r}")
            conn = duckdb.connect()
            conn.execute("SET TimeZone='UTC'")
            conn.execute(f"ATTACH '{PG_CONNECTION}' AS src (TYPE postgres)")
            table = conn.sql(
                "SELECT id, event_date, event_ts, payload FROM src.balt_data.events"
                f" WHERE event_ts >= '{window.start.isoformat()}'"
                f" AND event_ts < '{window.end.isoformat()}' ORDER BY id"
            ).to_arrow_table()
            conn.close()
            batches: list[pa.RecordBatch] = table.cast(SCHEMA).to_batches()
            return iter(batches)

    connector = _PostgresEvents()
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}  # the 13:00 row is outside [10:00, 12:00)

    spec = connector.streams()[0]
    out = tmp_path / "events.parquet"
    write_parquet(spec, connector.extract("events", WINDOW), out)
    count = duckdb.sql(f"SELECT count(*) FROM read_parquet('{out}')")
    assert count.fetchall() == [(3,)]


def test_postgres_connector_live_extraction(tmp_path: Path) -> None:
    """The shipped PostgresConnector against the real compose source."""
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(PG_CONNECTION, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS balt_data")
        conn.execute("DROP TABLE IF EXISTS balt_data.events")
        conn.execute(
            "CREATE TABLE balt_data.events ("
            "id bigint NOT NULL, event_date date NOT NULL, "
            "event_ts timestamptz NOT NULL, payload text)"
        )
        seed = [
            (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 15, tzinfo=UTC), "alpha"),
            (2, date(2026, 1, 1), datetime(2026, 1, 1, 10, 45, tzinfo=UTC), "beta"),
            (3, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "gamma"),
            (4, date(2026, 1, 1), datetime(2026, 1, 1, 13, 0, tzinfo=UTC), "outside-window"),
        ]
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO balt_data.events VALUES (%s, %s, %s, %s)", seed)

    connector = PostgresConnector(
        PG_CONNECTION,
        streams=(
            PostgresStream(
                spec=StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",)),
                relation="balt_data.events",
                time_column="event_ts",
            ),
        ),
    )
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}  # the 13:00 row is outside [10:00, 12:00)

    spec = connector.streams()[0]
    out = tmp_path / "events.parquet"
    write_parquet(spec, connector.extract("events", WINDOW), out)
    assert pyarrow.parquet.read_table(out).num_rows == 3


def test_file_writers_roundtrip(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    connector = _RowsConnector(SEED_ROWS)
    spec = connector.streams()[0]

    write_parquet(spec, connector.extract("events", WIDE_WINDOW), tmp_path / "flat.parquet")
    write_parquet(spec, connector.extract("events", WIDE_WINDOW), tmp_path / "partitioned")
    write_csv(spec, connector.extract("events", WIDE_WINDOW), tmp_path / "events.csv")
    write_jsonl(spec, connector.extract("events", WIDE_WINDOW), tmp_path / "events.jsonl")

    flat = duckdb.sql(f"SELECT count(*) FROM read_parquet('{tmp_path}/flat.parquet')")
    assert flat.fetchall() == [(3,)]

    partitioned = duckdb.sql(
        f"SELECT count(*), count(DISTINCT event_date) FROM read_parquet("
        f"'{tmp_path}/partitioned/*/*.parquet')"
    )
    assert partitioned.fetchall() == [(3, 2)]

    csv_rows = duckdb.sql(f"SELECT count(*) FROM read_csv_auto('{tmp_path}/events.csv')")
    assert csv_rows.fetchall() == [(3,)]

    json_rows = duckdb.sql(f"SELECT count(*) FROM read_json_auto('{tmp_path}/events.jsonl')")
    assert json_rows.fetchall() == [(3,)]

    lines = (tmp_path / "events.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 3
    assert json.loads(lines[1])["payload"] == "two"


def test_delta_append_partition_overwrite_and_merge() -> None:
    pytest.importorskip("deltalake")
    from balt.writers.delta import write_delta

    location = f"{S3_BUCKET_URI}/delta-events"
    _reset_s3_prefix("balt/delta-events")

    append_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="append", partition_by=("event_date",)
    )
    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    merge_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",)
    )

    # (a) append creates the table: day-01 gets ids 1,2 and day-02 gets id 3
    write_delta(
        append_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        location=location,
        storage_options=STORAGE_OPTIONS,
    )
    assert [row["id"] for row in _delta_rows(location)] == [1, 2, 3]

    # (b) predicated partition overwrite: day-01 replaced, day-02 untouched
    write_delta(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        location=location,
        storage_options=STORAGE_OPTIONS,
    )
    rows = _delta_rows(location)
    assert [row["id"] for row in rows] == [1, 3, 4]
    assert {row["id"]: row["payload"] for row in rows}[1] == "one-updated"

    # (c) idempotent rerun of the same window/load
    write_delta(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        location=location,
        storage_options=STORAGE_OPTIONS,
    )
    rerun = _delta_rows(location)
    assert [row["id"] for row in rerun] == [1, 3, 4]
    assert rerun == rows

    # (d) merge on primary key: id 1 updated, id 5 inserted, 3 and 4 untouched
    write_delta(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        location=location,
        storage_options=STORAGE_OPTIONS,
    )
    merged = {row["id"]: row["payload"] for row in _delta_rows(location)}
    assert merged == {1: "one-merged", 3: "three", 4: "four", 5: "five"}


def _lakekeeper_config() -> dict[str, str]:
    with urlopen(f"{LAKEKEEPER_MGMT}/warehouse", timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))
    entries = payload if isinstance(payload, list) else payload.get("warehouses", [])
    names = [entry.get("name") for entry in entries]
    assert "balt" in names, f"warehouse 'balt' not bootstrapped (found: {names})"
    return {
        "type": "rest",
        "uri": LAKEKEEPER_CATALOG,
        "warehouse": "balt",
        "s3.vended-credentials-enabled": "true",
    }


def test_iceberg_lakekeeper_append_partition_overwrite_and_merge() -> None:
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    config = _lakekeeper_config()
    namespace = "balt_test"

    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("lakekeeper", **config)
    if not catalog.namespace_exists(namespace):
        catalog.create_namespace(namespace)

    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    merge_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",)
    )

    def _fresh(table_name: str) -> str:
        ident = f"{namespace}.{table_name}"
        if catalog.table_exists(ident):
            catalog.drop_table(ident)
        return ident

    def _scan(ident: str) -> list[dict[str, Any]]:
        table = catalog.load_table(ident).scan().to_arrow()
        return sorted(table.to_pylist(), key=lambda row: row["id"])

    # partitioned overwrite: seed, replace day-01 only, rerun idempotently
    parts = _fresh("events_parts")
    write_iceberg(
        overwrite_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        table=parts,
        catalog_name="lakekeeper",
        catalog_config=config,
    )
    assert [row["id"] for row in _scan(parts)] == [1, 2, 3]

    write_iceberg(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        table=parts,
        catalog_name="lakekeeper",
        catalog_config=config,
    )
    rows = _scan(parts)
    assert [row["id"] for row in rows] == [1, 3, 4]
    assert {row["id"]: row["payload"] for row in rows}[1] == "one-updated"

    write_iceberg(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        table=parts,
        catalog_name="lakekeeper",
        catalog_config=config,
    )
    assert _scan(parts) == rows  # idempotent rerun

    # merge: seed then upsert ids 1 (update) and 5 (insert)
    merge_table = _fresh("events_merge")
    write_iceberg(
        overwrite_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        table=merge_table,
        catalog_name="lakekeeper",
        catalog_config=config,
    )
    write_iceberg(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        table=merge_table,
        catalog_name="lakekeeper",
        catalog_config=config,
    )
    merged = {row["id"]: row["payload"] for row in _scan(merge_table)}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}
