"""Integration tests against integration.compose.yaml.

 Stack under test: Postgres 17 (source and writer target), Silo (S3-compatible
 object store with bucket init), Lakekeeper and Apache Polaris (two Iceberg
 REST catalogs), MySQL 8.4 and ClickHouse (live writer/connector targets).
 Readiness polling lives in mise.toml / ci.yml — bring the stack up, wait for
 every poll, then:

     pytest -m integration
"""

import json
import os
from datetime import UTC, date, datetime
from functools import cache
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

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


# One endpoint for every vantage point (see integration.compose.yaml).
S3_ENDPOINT = "http://172.30.50.10:9000"
S3_BUCKET_URI = "s3://balt"
LAKEKEEPER_CATALOG = "http://localhost:8181/catalog"
LAKEKEEPER_MGMT = "http://localhost:8181/management/v1"
PG_CONNECTION = "host=localhost port=5432 user=postgres password=postgres dbname=postgres"
PG_DSN = "postgresql://postgres:postgres@localhost:5432/postgres"
MYSQL_DSN = "mysql://root:mysql-root@localhost:3306/balt"
MYSQL_ADMIN: dict[str, Any] = {
    "host": "localhost",
    "user": "root",
    "password": "mysql-root",
    "database": "balt",
}
CLICKHOUSE_DSN = "clickhouse://balt:balt@localhost:8123/balt"
POLARIS_CATALOG_URI = "http://localhost:8281/api/catalog"
POLARIS_MGMT = "http://localhost:8281/api/management/v1"
POLARIS_WAREHOUSE = "balt_polaris"
POLARIS_CATALOG_ROLE = "balt_test_role"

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


def test_postgres_writer_live_load() -> None:
    """write_postgres against the real compose source: all three write modes."""
    psycopg = pytest.importorskip("psycopg")
    from balt.writers.postgres import write_postgres

    def _rows(relation: str) -> list[tuple[Any, ...]]:
        with psycopg.connect(PG_DSN, autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute(f"SELECT id, event_date, event_ts, payload FROM {relation} ORDER BY id")
                return list(cursor.fetchall())

    with psycopg.connect(PG_DSN, autocommit=True) as connection:
        connection.execute("CREATE SCHEMA IF NOT EXISTS balt_data")
        connection.execute("DROP TABLE IF EXISTS balt_data.writer_events")
        connection.execute("DROP TABLE IF EXISTS balt_data.writer_events_merge")

    append_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    merge_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))

    # (a) unpartitioned append creates the table from the declared schema
    write_postgres(
        append_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=PG_DSN,
        table="balt_data.writer_events",
    )
    seeded = _rows("balt_data.writer_events")
    assert [(row[0], row[3]) for row in seeded] == [(1, "one"), (2, "two"), (3, "three")]

    # (b) partitioned overwrite: day-01 replaced, day-02 untouched
    write_postgres(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=PG_DSN,
        table="balt_data.writer_events",
    )
    rows = _rows("balt_data.writer_events")
    assert rows == [
        (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 30, tzinfo=UTC), "one-updated"),
        (3, date(2026, 1, 2), datetime(2026, 1, 2, 10, 0, tzinfo=UTC), "three"),
        (4, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "four"),
    ]

    # (c) idempotent rerun of the same window/load
    write_postgres(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=PG_DSN,
        table="balt_data.writer_events",
    )
    assert _rows("balt_data.writer_events") == rows

    # (d) merge on a PRIMARY KEY table (the constraint is emitted iff merge)
    write_postgres(
        merge_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=PG_DSN,
        table="balt_data.writer_events_merge",
    )
    write_postgres(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        dsn=PG_DSN,
        table="balt_data.writer_events_merge",
    )
    merged = {row[0]: row[3] for row in _rows("balt_data.writer_events_merge")}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}


def test_spec_5_4_file_writers_roundtrip(tmp_path: Path) -> None:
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


def test_spec_5_3_delta_append_partition_overwrite_and_merge() -> None:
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


def _polaris_token() -> str:
    """OAuth token for Polaris's static bootstrap principal (root)."""
    request = Request(
        f"{POLARIS_CATALOG_URI}/v1/oauth/tokens",
        data=(
            "grant_type=client_credentials&client_id=root"
            "&client_secret=balt-root-secret&scope=PRINCIPAL_ROLE:ALL"
        ).encode("ascii"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urlopen(request, timeout=30) as response:
        return str(json.loads(response.read().decode("utf-8"))["access_token"])


def _polaris_mgmt(method: str, path: str, payload: dict[str, Any] | None, token: str) -> int:
    """One Polaris management-API call; return the status instead of raising."""
    request = Request(
        f"{POLARIS_MGMT}{path}",
        data=json.dumps(payload).encode("utf-8") if payload is not None else None,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Polaris-Realm": "POLARIS",
        },
        method=method,
    )
    try:
        with urlopen(request, timeout=30) as response:
            return response.status
    except HTTPError as exc:
        return exc.code


@cache
def _polaris_config() -> dict[str, str]:
    """Create the Polaris catalog if needed and return its pyiceberg config.

    Polaris runs an in-memory metastore, so each container starts empty and
    this bootstraps once per test process. Repeats against a live container
    stay safe: catalog existence is checked with GET first, and the role,
    grant, and role-link calls answer 201 even when already in place.
    """
    token = _polaris_token()
    status = _polaris_mgmt("GET", f"/catalogs/{POLARIS_WAREHOUSE}", None, token)
    if status == 404:
        status = _polaris_mgmt(
            "POST",
            "/catalogs",
            {
                "name": POLARIS_WAREHOUSE,
                "type": "INTERNAL",
                "properties": {"default-base-location": f"{S3_BUCKET_URI}/polaris"},
                "storageConfigInfo": {
                    "storageType": "S3",
                    "allowedLocations": [S3_BUCKET_URI],
                    "endpoint": S3_ENDPOINT,
                    "endpointInternal": S3_ENDPOINT,
                    "pathStyleAccess": True,
                    "region": "us-east-1",
                },
            },
            token,
        )
    assert status in (200, 201), f"Polaris catalog bootstrap failed: HTTP {status}"

    # Root is a service principal, not a catalog principal: bind a catalog role
    # holding CATALOG_MANAGE_CONTENT into its activated service_admin role —
    # the same grant dance the upstream quickstart performs for its user.
    role: dict[str, Any] = {"catalogRole": {"name": POLARIS_CATALOG_ROLE, "properties": {}}}
    status = _polaris_mgmt("POST", f"/catalogs/{POLARIS_WAREHOUSE}/catalog-roles", role, token)
    assert status in (201, 409), f"creating Polaris catalog role failed: HTTP {status}"
    status = _polaris_mgmt(
        "PUT",
        f"/catalogs/{POLARIS_WAREHOUSE}/catalog-roles/{POLARIS_CATALOG_ROLE}/grants",
        {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"},
        token,
    )
    assert status in (200, 201), f"granting Polaris catalog privilege failed: HTTP {status}"
    status = _polaris_mgmt(
        "PUT",
        f"/principal-roles/service_admin/catalog-roles/{POLARIS_WAREHOUSE}",
        role,
        token,
    )
    assert status in (200, 201), f"binding Polaris catalog role failed: HTTP {status}"
    return {
        "type": "rest",
        "uri": POLARIS_CATALOG_URI,
        "warehouse": POLARIS_WAREHOUSE,
        "credential": "root:balt-root-secret",
        "scope": "PRINCIPAL_ROLE:ALL",
        "oauth2-server-uri": f"{POLARIS_CATALOG_URI}/v1/oauth/tokens",
        "s3.endpoint": S3_ENDPOINT,
        "s3.access-key-id": "balt-admin",
        "s3.secret-access-key": "balt-secret-password",
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
    }


def _iceberg_catalog_config(catalog_key: str) -> tuple[str, dict[str, str]]:
    """`(catalog_name, catalog_config)` for one of the stack's Iceberg REST catalogs."""
    if catalog_key == "lakekeeper":
        return "lakekeeper", _lakekeeper_config()
    return "polaris", _polaris_config()


@pytest.mark.parametrize("catalog_key", ["lakekeeper", "polaris"])
def test_spec_5_2_iceberg_append_partition_overwrite_and_merge(catalog_key: str) -> None:
    """write_iceberg's append/partition-overwrite/merge contract on both catalogs."""
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    catalog_name, config = _iceberg_catalog_config(catalog_key)
    namespace = "balt_test"

    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(catalog_name, **config)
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
        catalog_name=catalog_name,
        catalog_config=config,
    )
    assert [row["id"] for row in _scan(parts)] == [1, 2, 3]

    write_iceberg(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        table=parts,
        catalog_name=catalog_name,
        catalog_config=config,
    )
    rows = _scan(parts)
    assert [row["id"] for row in rows] == [1, 3, 4]
    assert {row["id"]: row["payload"] for row in rows}[1] == "one-updated"

    write_iceberg(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        table=parts,
        catalog_name=catalog_name,
        catalog_config=config,
    )
    assert _scan(parts) == rows  # idempotent rerun

    # merge: seed then upsert ids 1 (update) and 5 (insert)
    merge_table = _fresh("events_merge")
    write_iceberg(
        overwrite_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        table=merge_table,
        catalog_name=catalog_name,
        catalog_config=config,
    )
    write_iceberg(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        table=merge_table,
        catalog_name=catalog_name,
        catalog_config=config,
    )
    merged = {row["id"]: row["payload"] for row in _scan(merge_table)}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}


@pytest.mark.parametrize("catalog_key", ["lakekeeper", "polaris"])
def test_spec_4_3_iceberg_writer_never_emits_equality_deletes(catalog_key: str) -> None:
    """SPEC 4.3: partition overwrite and merge commit copy-on-write snapshots
    with zero v2 equality-delete content, on both catalogs."""
    pytest.importorskip("pyiceberg")
    from balt.writers.iceberg import write_iceberg

    catalog_name, config = _iceberg_catalog_config(catalog_key)
    namespace = "balt_test"

    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(catalog_name, **config)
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

    def _load(spec: StreamSpec, rows: list[Row], ident: str) -> None:
        write_iceberg(
            spec,
            _RowsConnector(rows).extract("events", WIDE_WINDOW),
            table=ident,
            catalog_name=catalog_name,
            catalog_config=config,
        )

    # Partitioned overwrite: seed, replace day-01, idempotent rerun.
    parts = _fresh("events_cow_parts")
    _load(overwrite_spec, SEED_ROWS, parts)
    _load(overwrite_spec, DAY1_RELOAD_ROWS, parts)
    _load(overwrite_spec, DAY1_RELOAD_ROWS, parts)

    # Merge: seed, then upsert ids 1 (update) and 5 (insert).
    merge_table = _fresh("events_cow_merge")
    _load(overwrite_spec, SEED_ROWS, merge_table)
    _load(merge_spec, MERGE_ROWS, merge_table)

    # pyiceberg's overwrite = predicate delete + append. The delete commits as
    # DELETE (whole files dropped metadata-only) or OVERWRITE (rows rewritten
    # copy-on-write); the load itself commits as APPEND. None of the three
    # writes a v2 delete file — equality or position — which is the observable
    # form of §4.3's "never equality deletes": any delete-file content in a
    # summary proves a non-copy-on-write write path.
    cow_operations = ("append", "overwrite", "delete")
    forbidden_keys = (
        "added-delete-files",
        "removed-delete-files",
        "total-delete-files",
        "added-equality-deletes",
        "removed-equality-deletes",
        "total-equality-deletes",
        "added-equality-delete-files",
        "removed-equality-delete-files",
        "added-position-deletes",
        "removed-position-deletes",
        "total-position-deletes",
        "added-position-delete-files",
        "removed-position-delete-files",
    )
    for ident in (parts, merge_table):
        snapshots = catalog.load_table(ident).snapshots()
        assert snapshots, f"{ident}: expected at least one committed snapshot"
        for snapshot in snapshots:
            summary = snapshot.summary
            operation = summary.operation if summary is not None else None
            assert operation is not None, (
                f"{ident} snapshot {snapshot.snapshot_id}: missing summary/operation"
            )
            assert operation.value in cow_operations, (
                f"{ident} snapshot {snapshot.snapshot_id}: operation "
                f"{operation.value!r} is not a copy-on-write operation"
            )
            for key in forbidden_keys:
                value = summary.get(key) if summary is not None else None
                assert value in (None, "0"), (
                    f"{ident} snapshot {snapshot.snapshot_id}: {key}={value!r} "
                    "— the writer must never emit v2 delete files"
                )


@pytest.mark.parametrize("catalog_key", ["lakekeeper", "polaris"])
def test_iceberg_connector_live_extraction(catalog_key: str) -> None:
    """The shipped IcebergConnector reads back what write_iceberg wrote, on both catalogs."""
    pytest.importorskip("pyiceberg")
    from balt.connectors.iceberg import IcebergConnector, IcebergStream
    from balt.writers.iceberg import write_iceberg

    catalog_name, config = _iceberg_catalog_config(catalog_key)
    namespace = "balt_test"

    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(catalog_name, **config)
    if not catalog.namespace_exists(namespace):
        catalog.create_namespace(namespace)

    ident = f"{namespace}.events_extract"
    if catalog.table_exists(ident):
        catalog.drop_table(ident)
    write_iceberg(
        StreamSpec(
            name="events",
            schema=SCHEMA,
            write_mode="overwrite_partition",
            partition_by=("event_date",),
        ),
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        table=ident,
        catalog_name=catalog_name,
        catalog_config=config,
    )

    connector = IcebergConnector(
        catalog_name,
        config,
        streams=(
            IcebergStream(
                spec=StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",)),
                table=ident,
                time_column="event_ts",
            ),
        ),
    )
    counts = assert_connector_contract(connector, WIDE_WINDOW)
    assert counts == {"events": 3}

    empty = ExtractWindow(
        start=datetime(2026, 2, 1, tzinfo=UTC),
        end=datetime(2026, 2, 2, tzinfo=UTC),
        partition_column="event_date",
    )
    assert assert_connector_contract(connector, empty) == {"events": 0}

    # re-extraction of an unchanged window is deterministic (same snapshot)
    first = pa.Table.from_batches(list(connector.extract("events", WIDE_WINDOW)))
    second = pa.Table.from_batches(list(connector.extract("events", WIDE_WINDOW)))
    assert first.equals(second)


def test_mysql_connector_live_extraction() -> None:
    """The shipped MySQLConnector against the real compose server."""
    pymysql = pytest.importorskip("pymysql")
    from balt.connectors.mysql import MySQLConnector, MySQLStream

    with pymysql.connect(**MYSQL_ADMIN, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS balt_events")
            cursor.execute(
                "CREATE TABLE balt_events ("
                "id BIGINT NOT NULL, event_date DATE NOT NULL, "
                "event_ts DATETIME(6) NOT NULL, payload TEXT)"
            )
            cursor.executemany(
                "INSERT INTO balt_events VALUES (%s, %s, %s, %s)",
                [
                    (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 15), "alpha"),
                    (2, date(2026, 1, 1), datetime(2026, 1, 1, 10, 45), "beta"),
                    (3, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30), "gamma"),
                    (4, date(2026, 1, 1), datetime(2026, 1, 1, 13, 0), "outside-window"),
                ],
            )

    connector = MySQLConnector(
        MYSQL_DSN,
        streams=(
            MySQLStream(
                spec=StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",)),
                relation="balt.balt_events",
                time_column="event_ts",
            ),
        ),
    )
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}  # the 13:00 row is outside [10:00, 12:00)

    empty = ExtractWindow(
        start=datetime(2026, 1, 1, 14, tzinfo=UTC),
        end=datetime(2026, 1, 1, 15, tzinfo=UTC),
        partition_column="event_date",
    )
    assert assert_connector_contract(connector, empty) == {"events": 0}


def test_mysql_writer_live_load() -> None:
    """write_mysql against the real compose server: all three write modes."""
    pymysql = pytest.importorskip("pymysql")
    from balt.writers.mysql import write_mysql

    table = "writer_events"
    merge_table = "writer_events_merge"

    def _rows(relation: str) -> list[tuple[Any, ...]]:
        with pymysql.connect(**MYSQL_ADMIN, autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute(f"SELECT id, event_date, event_ts, payload FROM {relation} ORDER BY id")
                return list(cursor.fetchall())

    with pymysql.connect(**MYSQL_ADMIN, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")
            cursor.execute(f"DROP TABLE IF EXISTS {merge_table}")

    append_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="append")
    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    merge_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))

    # (a) unpartitioned append creates the table from the declared schema
    write_mysql(
        append_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=MYSQL_DSN,
        table=table,
    )
    assert [(row[0], row[3]) for row in _rows(table)] == [(1, "one"), (2, "two"), (3, "three")]

    # (b) partitioned overwrite: day-01 replaced, day-02 untouched
    write_mysql(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=MYSQL_DSN,
        table=table,
    )
    rows = _rows(table)
    assert rows == [
        (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 30), "one-updated"),
        (3, date(2026, 1, 2), datetime(2026, 1, 2, 10, 0), "three"),
        (4, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30), "four"),
    ]

    # (c) idempotent rerun of the same window/load
    write_mysql(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=MYSQL_DSN,
        table=table,
    )
    assert _rows(table) == rows

    # (d) merge on a PRIMARY KEY table (the constraint is emitted iff merge)
    write_mysql(
        merge_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=MYSQL_DSN,
        table=merge_table,
    )
    write_mysql(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        dsn=MYSQL_DSN,
        table=merge_table,
    )
    merged = {row[0]: row[3] for row in _rows(merge_table)}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}


def test_clickhouse_connector_live_extraction() -> None:
    """The shipped ClickHouseConnector against the real compose server."""
    clickhouse_connect = pytest.importorskip("clickhouse_connect")
    from balt.connectors.clickhouse import ClickHouseConnector, ClickHouseStream

    client = clickhouse_connect.get_client(dsn=CLICKHOUSE_DSN)
    client.command("DROP TABLE IF EXISTS balt_events")
    client.command(
        "CREATE TABLE balt_events ("
        "id Int64, event_date Date, event_ts DateTime64(6, 'UTC'), payload String)"
        " ENGINE = MergeTree ORDER BY id"
    )
    client.insert(
        "balt_events",
        [
            [1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 15, tzinfo=UTC), "alpha"],
            [2, date(2026, 1, 1), datetime(2026, 1, 1, 10, 45, tzinfo=UTC), "beta"],
            [3, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30, tzinfo=UTC), "gamma"],
            [4, date(2026, 1, 1), datetime(2026, 1, 1, 13, 0, tzinfo=UTC), "outside-window"],
        ],
        column_names=["id", "event_date", "event_ts", "payload"],
    )

    connector = ClickHouseConnector(
        CLICKHOUSE_DSN,
        streams=(
            ClickHouseStream(
                spec=StreamSpec(name="events", schema=SCHEMA, partition_by=("event_date",)),
                relation="balt_events",
                time_column="event_ts",
            ),
        ),
    )
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 3}  # the 13:00 row is outside [10:00, 12:00)

    empty = ExtractWindow(
        start=datetime(2026, 1, 1, 14, tzinfo=UTC),
        end=datetime(2026, 1, 1, 15, tzinfo=UTC),
        partition_column="event_date",
    )
    assert assert_connector_contract(connector, empty) == {"events": 0}


def test_clickhouse_writer_live_load() -> None:
    """write_clickhouse against the real compose server: partition overwrite and merge."""
    clickhouse_connect = pytest.importorskip("clickhouse_connect")
    from balt.writers.clickhouse import write_clickhouse

    parts = "writer_events_parts"
    merge_table = "writer_events_merge"

    def _rows(relation: str, *, final: bool = False) -> list[tuple[Any, ...]]:
        client = clickhouse_connect.get_client(dsn=CLICKHOUSE_DSN)
        suffix = " FINAL" if final else ""
        result = client.query(
            f"SELECT id, event_date, event_ts, payload FROM {relation}{suffix} ORDER BY id"
        )
        return [tuple(row) for row in result.result_rows]

    client = clickhouse_connect.get_client(dsn=CLICKHOUSE_DSN)
    client.command(f"DROP TABLE IF EXISTS {parts}")
    client.command(f"DROP TABLE IF EXISTS {merge_table}")

    overwrite_spec = StreamSpec(
        name="events", schema=SCHEMA, write_mode="overwrite_partition", partition_by=("event_date",)
    )
    merge_spec = StreamSpec(name="events", schema=SCHEMA, write_mode="merge", primary_key=("id",))

    # (a) partitioned overwrite creates the partitioned MergeTree table
    write_clickhouse(
        overwrite_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=CLICKHOUSE_DSN,
        table=parts,
    )
    assert [(row[0], row[3]) for row in _rows(parts)] == [(1, "one"), (2, "two"), (3, "three")]

    # (b) day-01 replaced via DROP PARTITION, day-02 untouched
    write_clickhouse(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=CLICKHOUSE_DSN,
        table=parts,
    )
    rows = _rows(parts)
    assert rows == [
        (1, date(2026, 1, 1), datetime(2026, 1, 1, 10, 30), "one-updated"),
        (3, date(2026, 1, 2), datetime(2026, 1, 2, 10, 0), "three"),
        (4, date(2026, 1, 1), datetime(2026, 1, 1, 11, 30), "four"),
    ]

    # (c) idempotent rerun of the same window/load
    write_clickhouse(
        overwrite_spec,
        _RowsConnector(DAY1_RELOAD_ROWS).extract("events", WIDE_WINDOW),
        dsn=CLICKHOUSE_DSN,
        table=parts,
    )
    assert _rows(parts) == rows

    # (d) merge into ReplacingMergeTree (engine is fixed at creation); dedup is
    # eventual, so the converged read uses FINAL
    write_clickhouse(
        merge_spec,
        _RowsConnector(SEED_ROWS).extract("events", WIDE_WINDOW),
        dsn=CLICKHOUSE_DSN,
        table=merge_table,
    )
    write_clickhouse(
        merge_spec,
        _RowsConnector(MERGE_ROWS).extract("events", WIDE_WINDOW),
        dsn=CLICKHOUSE_DSN,
        table=merge_table,
    )
    merged = {row[0]: row[3] for row in _rows(merge_table, final=True)}
    assert merged == {1: "one-merged", 2: "two", 3: "three", 5: "five"}
