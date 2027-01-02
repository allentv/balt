"""Live Snowflake tests — a real account, never the compose stack.

 Snowflake cannot run in compose, so this suite is gated twice: locally it
 skips until BALT_SNOWFLAKE_{ACCOUNT,USER,PASSWORD,DATABASE,SCHEMA,WAREHOUSE}
 are exported; in CI it runs only through the manually dispatched
 .github/workflows/snowflake.yml, whose secrets gate fails before pytest when
 any of those six is missing — an unconfigured run can never look green.
 Every test writes to a uniquely named BALT_IT_* table and drops it in
 teardown. Role is optional (BALT_SNOWFLAKE_ROLE).
"""

import os
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pytest

from balt import ExtractResult, ExtractWindow, StreamSpec
from balt.connectors.snowflake import SnowflakeConnector, SnowflakeStream
from balt.testing import assert_connector_contract
from balt.writers.snowflake import write_snowflake

_REQUIRED = ("ACCOUNT", "USER", "PASSWORD", "DATABASE", "SCHEMA", "WAREHOUSE")

# An unset GitHub secret arrives as an empty env var; pydantic-settings would
# hand role="" straight to the driver. Normalize empty to absent up front.
for _name in ("ROLE", *_REQUIRED):
    if not os.environ.get(f"BALT_SNOWFLAKE_{_name}"):
        os.environ.pop(f"BALT_SNOWFLAKE_{_name}", None)


def _credentials_configured() -> bool:
    return all(os.environ.get(f"BALT_SNOWFLAKE_{name}") for name in _REQUIRED)


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _credentials_configured(),
        reason=(
            "Snowflake credentials not configured: export BALT_SNOWFLAKE_ACCOUNT, "
            "BALT_SNOWFLAKE_USER, BALT_SNOWFLAKE_PASSWORD, BALT_SNOWFLAKE_DATABASE, "
            "BALT_SNOWFLAKE_SCHEMA and BALT_SNOWFLAKE_WAREHOUSE (CI: the manual "
            "snowflake workflow supplies them from repository secrets)"
        ),
    ),
]

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("payload", pa.string()),
    ]
)

DAY1 = date(2026, 1, 1)
DAY2 = date(2026, 1, 2)

# event_ts window: rows 1 (10:15) and 2 (11:00) are inside, row 4 (13:00)
# and row 3 (next day) are outside — same shape as the compose suite.
WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
    partition_column="event_date",
)
WIDE_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 3, tzinfo=UTC),
    partition_column="event_date",
)
EMPTY_WINDOW = ExtractWindow(
    start=datetime(2025, 6, 1, tzinfo=UTC),
    end=datetime(2025, 6, 2, tzinfo=UTC),
    partition_column="event_date",
)


def _row(id_: int, day: date, hour: int, minute: int, payload: str) -> dict[str, Any]:
    return {
        "id": id_,
        "event_date": day,
        "event_ts": datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC),
        "payload": payload,
    }


SEED = [
    _row(1, DAY1, 10, 15, "one"),
    _row(2, DAY1, 11, 0, "two"),
    _row(3, DAY2, 10, 0, "three"),
    _row(4, DAY1, 13, 0, "four"),
]
DAY1_RELOAD = [
    _row(1, DAY1, 10, 30, "one-reloaded"),
    _row(4, DAY1, 13, 30, "four-updated"),
]
MERGE_ROWS = [
    _row(1, DAY1, 10, 45, "one-merged"),
    _row(5, DAY1, 11, 45, "five"),
]


def _env(name: str) -> str:
    return os.environ[f"BALT_SNOWFLAKE_{name}"]


def _connect() -> Any:
    """Raw admin connection (drift DDL, teardown drops); the driver loads lazily."""
    import snowflake.connector

    return snowflake.connector.connect(
        account=_env("ACCOUNT"),
        user=_env("USER"),
        password=_env("PASSWORD"),
        database=_env("DATABASE"),
        schema=_env("SCHEMA"),
        warehouse=_env("WAREHOUSE"),
        **({"role": os.environ["BALT_SNOWFLAKE_ROLE"]} if os.environ.get("BALT_SNOWFLAKE_ROLE") else {}),
    )


def _spec(**kwargs: Any) -> StreamSpec:
    defaults: dict[str, Any] = {"name": "events", "schema": SCHEMA, "primary_key": ("id",)}
    defaults.update(kwargs)
    return StreamSpec(**defaults)


def _result(rows: list[dict[str, Any]]) -> ExtractResult:
    return iter(pa.Table.from_pylist(rows, schema=SCHEMA).to_batches())


def _write(spec: StreamSpec, rows: list[dict[str, Any]], table: str) -> None:
    write_snowflake(
        spec,
        _result(rows),
        account=_env("ACCOUNT"),
        user=_env("USER"),
        password=_env("PASSWORD"),
        database=_env("DATABASE"),
        schema=_env("SCHEMA"),
        warehouse=_env("WAREHOUSE"),
        role=os.environ.get("BALT_SNOWFLAKE_ROLE") or None,
        table=table,
    )


def _connector(table: str) -> SnowflakeConnector:
    """Connector over the same table; settings come from BALT_SNOWFLAKE_* env only."""
    return SnowflakeConnector(
        streams=(
            SnowflakeStream(
                spec=_spec(),
                table=f'{_env("DATABASE")}.{_env("SCHEMA")}.{table}',
                time_column="event_ts",
            ),
        )
    )


def _rows(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture
def new_table() -> Iterator[Callable[[], str]]:
    """Yield a unique-name factory; drop every table the test created afterwards."""
    created: list[str] = []

    def _make() -> str:
        name = f"BALT_IT_{uuid4().hex[:10].upper()}"
        created.append(name)
        return name

    yield _make

    if created:
        connection = _connect()
        try:
            cursor = connection.cursor()
            try:
                for name in created:
                    cursor.execute(f'DROP TABLE IF EXISTS "{name}"')
            finally:
                cursor.close()
        finally:
            connection.close()


def test_append_write_passes_the_connector_contract(new_table: Callable[[], str]) -> None:
    table = new_table()
    _write(_spec(), SEED, table)
    counts = assert_connector_contract(_connector(table), WINDOW)
    assert counts == {"events": 2}


def test_extract_of_the_same_window_is_idempotent(new_table: Callable[[], str]) -> None:
    table = new_table()
    _write(_spec(), SEED, table)
    first = _rows(_connector(table).extract("events", WIDE_WINDOW))
    second = _rows(_connector(table).extract("events", WIDE_WINDOW))
    assert len(first) == 4
    assert first == second


def test_empty_window_yields_a_valid_zero_row_stream(new_table: Callable[[], str]) -> None:
    table = new_table()
    _write(_spec(), SEED, table)
    counts = assert_connector_contract(_connector(table), EMPTY_WINDOW)
    assert counts == {"events": 0}


def test_merge_upserts_by_primary_key(new_table: Callable[[], str]) -> None:
    table = new_table()
    _write(_spec(), SEED, table)
    _write(_spec(write_mode="merge"), MERGE_ROWS, table)
    by_id = {row["id"]: row for row in _rows(_connector(table).extract("events", WIDE_WINDOW))}
    assert sorted(by_id) == [1, 2, 3, 4, 5]
    assert by_id[1]["payload"] == "one-merged"  # updated in place
    assert by_id[1]["event_ts"] == datetime(2026, 1, 1, 10, 45, tzinfo=UTC)
    assert by_id[2]["payload"] == "two"  # untouched by the merge
    assert by_id[5]["payload"] == "five"  # inserted


def test_partition_overwrite_replaces_only_its_partition_and_reruns_clean(
    new_table: Callable[[], str],
) -> None:
    table = new_table()
    overwrite = _spec(write_mode="overwrite_partition", partition_by=("event_date",))
    _write(overwrite, SEED, table)
    _write(overwrite, DAY1_RELOAD, table)
    first = _rows(_connector(table).extract("events", WIDE_WINDOW))
    # day1 fully replaced (ids 1 and 4 rewritten, id 2 gone); day2 (id 3) untouched
    assert [(row["id"], row["payload"]) for row in first] == [
        (1, "one-reloaded"),
        (3, "three"),
        (4, "four-updated"),
    ]
    _write(overwrite, DAY1_RELOAD, table)  # rerun: same load, same table state
    assert _rows(_connector(table).extract("events", WIDE_WINDOW)) == first


def test_missing_table_fails_loudly_with_zero_batches(new_table: Callable[[], str]) -> None:
    connector = _connector(new_table())
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="not found"):
        for batch in connector.extract("events", WINDOW):
            batches.append(batch)
    assert batches == []


def test_dropped_declared_column_fails_with_zero_batches(new_table: Callable[[], str]) -> None:
    table = new_table()
    connection = _connect()
    try:
        cursor = connection.cursor()
        try:
            # source drift: the table predates the spec's payload column
            cursor.execute(
                f'CREATE TABLE "{table}" ("id" NUMBER(38,0) NOT NULL, '
                '"event_date" DATE NOT NULL, "event_ts" TIMESTAMP_TZ NOT NULL)'
            )
            cursor.execute(
                f"INSERT INTO \"{table}\" VALUES (1, '2026-01-01', "
                "CAST('2026-01-01 10:00:00 +00:00' AS TIMESTAMP_TZ))"
            )
        finally:
            cursor.close()
    finally:
        connection.close()
    batches: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="missing a declared column"):
        for batch in _connector(table).extract("events", WIDE_WINDOW):
            batches.append(batch)
    assert batches == []
