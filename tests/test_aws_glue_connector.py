"""Unit tests for the AWS Glue connector: AGENTS.md's five mandated cases.

The Glue client is faked at the module-level ``_client`` factory seam — no AWS
account, no boto3 — and the fake records every operation so the read-only
guarantee is asserted directly.
"""

import sys
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.aws_glue import (
    COLUMNS_SPEC,
    DATABASES_SPEC,
    PARTITIONS_SPEC,
    TABLES_SPEC,
    AWSGlueConnector,
    AWSGlueSettings,
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

CATALOG_ID = "123456789012"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)
BOUNDARY_WINDOW = ExtractWindow(
    start=datetime(2026, 6, 1, 10, tzinfo=UTC),
    end=datetime(2026, 6, 1, 12, tzinfo=UTC),
)

#: Row counts of the canonical catalog inside WINDOW (see ``_catalog``).
CANONICAL_COUNTS = {"databases": 1, "tables": 2, "columns": 6, "partitions": 2}


def _utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=UTC)


class ClientError(Exception):
    """Stand-in for ``botocore.exceptions.ClientError`` (boto3 is not installed in unit tests)."""


def _database(name: str, create_time: datetime, **overrides: Any) -> dict[str, Any]:
    database: dict[str, Any] = {
        "Name": name,
        "Description": f"{name} database",
        "LocationUri": f"s3://example-bucket/{name}/",
        "Parameters": {"team": "data-eng"},
        "CatalogId": CATALOG_ID,
        "CreateTime": create_time,
    }
    database.update(overrides)
    return database


def _table(database: str, name: str, update_time: datetime, **overrides: Any) -> dict[str, Any]:
    table: dict[str, Any] = {
        "Name": name,
        "DatabaseName": database,
        "Description": f"{name} table",
        "Owner": CATALOG_ID,
        "Parameters": {"classification": "parquet"},
        "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {
            "Location": f"s3://example-bucket/{database}/{name}/",
            "Columns": [
                {"Name": "id", "Type": "string", "Comment": "primary key"},
                {"Name": "ts", "Type": "timestamp"},
            ],
        },
        "PartitionKeys": [{"Name": "dt", "Type": "string", "Comment": "partition key"}],
        "CreateTime": update_time,
        "UpdateTime": update_time,
        "LastAccessTime": update_time,
        "LastAnalyzedTime": update_time,
    }
    table.update(overrides)
    return table


def _partition(values: list[str], creation_time: datetime, **overrides: Any) -> dict[str, Any]:
    partition: dict[str, Any] = {
        "Values": values,
        "StorageDescriptor": {"Location": f"s3://example-bucket/parts/dt={values[0]}/"},
        "Parameters": {"classification": "parquet"},
        "CreationTime": creation_time,
        "LastAccessTime": creation_time,
        "LastAnalyzedTime": creation_time,
    }
    partition.update(overrides)
    return partition


class FakeGlueClient:
    """In-memory Glue client: canned pages honoring ``NextToken``, recorded calls."""

    def __init__(
        self,
        *,
        databases: list[dict[str, Any]] | None = None,
        tables: dict[str, list[dict[str, Any]]] | None = None,
        partitions: dict[tuple[str, str], list[dict[str, Any]]] | None = None,
        page_size: int = 100,
        failures: dict[str, Exception] | None = None,
        malformed: str | None = None,
    ) -> None:
        self.databases = list(databases or [])
        self.tables = {name: list(rows) for name, rows in (tables or {}).items()}
        self.partitions = {key: list(rows) for key, rows in (partitions or {}).items()}
        self.page_size = page_size
        self.failures = dict(failures or {})
        self.malformed = malformed
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.region: str | None = None

    def _page(
        self, operation: str, key: str, items: list[dict[str, Any]], kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        self.calls.append((operation, kwargs))
        if operation in self.failures:
            raise self.failures[operation]
        if operation == self.malformed:
            return {key: "not-a-list"}
        offset = int(kwargs.get("NextToken") or 0)
        page = items[offset : offset + self.page_size]
        response: dict[str, Any] = {key: page}
        if offset + self.page_size < len(items):
            response["NextToken"] = str(offset + self.page_size)
        return response

    def get_databases(self, **kwargs: Any) -> dict[str, Any]:
        return self._page("get_databases", "DatabaseList", self.databases, kwargs)

    def get_tables(self, **kwargs: Any) -> dict[str, Any]:
        database_name: str = kwargs["DatabaseName"]
        return self._page("get_tables", "TableList", self.tables.get(database_name, []), kwargs)

    def get_partitions(self, **kwargs: Any) -> dict[str, Any]:
        key: tuple[str, str] = (kwargs["DatabaseName"], kwargs["TableName"])
        return self._page("get_partitions", "Partitions", self.partitions.get(key, []), kwargs)


def _catalog(**kwargs: Any) -> FakeGlueClient:
    """The canonical catalog: rows inside WINDOW plus out-of-window distractors."""
    return FakeGlueClient(
        databases=[
            _database("analytics", _utc(2026, 1, 1, 0, 10)),
            _database("staging", _utc(2025, 12, 31, 12, 0)),
        ],
        tables={
            "analytics": [
                _table("analytics", "events", _utc(2026, 1, 1, 0, 20)),
                _table("analytics", "archive", _utc(2025, 11, 1, 9, 0)),
            ],
            "staging": [_table("staging", "raw_events", _utc(2026, 1, 1, 0, 50))],
        },
        partitions={
            ("analytics", "events"): [
                _partition(["2026-01-01"], _utc(2026, 1, 1, 0, 30)),
                _partition(["2025-12-31"], _utc(2025, 12, 31, 23, 59)),
            ],
            ("analytics", "archive"): [_partition(["2025-06-01"], _utc(2025, 6, 1, 8, 0))],
            ("staging", "raw_events"): [_partition(["2026-01-01"], _utc(2026, 1, 1, 0, 45))],
        },
        **kwargs,
    )


def _install(monkeypatch: pytest.MonkeyPatch, client: FakeGlueClient) -> FakeGlueClient:
    """Route the connector's client factory seam to ``client`` (region recorded)."""

    def factory(region: str) -> FakeGlueClient:
        client.region = region
        return client

    monkeypatch.setattr("balt.connectors.aws_glue.connector._client", factory)
    return client


def _connector(**overrides: Any) -> AWSGlueConnector:
    return AWSGlueConnector(**overrides)


def _row_list(batches: Iterable[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _extract_with(
    monkeypatch: pytest.MonkeyPatch,
    client: FakeGlueClient,
    stream: str,
    window: ExtractWindow = WINDOW,
    **overrides: Any,
) -> list[pa.RecordBatch]:
    _install(monkeypatch, client)
    return list(_connector(**overrides).extract(stream, window))


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_GLUE_REGION", "us-east-1")
    monkeypatch.delenv("BALT_AWS_GLUE_CATALOG_ID", raising=False)
    monkeypatch.delenv("BALT_AWS_GLUE_DATABASES", raising=False)


# --- declarations and configuration (1.1, 1.2, 2.1) -------------------------


def test_streams_declares_four_specs_without_contacting_glue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_client(region: str) -> Any:
        pytest.fail("streams() must not create a Glue client")

    monkeypatch.setattr("balt.connectors.aws_glue.connector._client", fail_client)
    connector = _connector()
    assert connector.streams() == (
        DATABASES_SPEC,
        TABLES_SPEC,
        COLUMNS_SPEC,
        PARTITIONS_SPEC,
    )
    expected_window_column = {
        "databases": "create_time",
        "tables": "update_time",
        "columns": "update_time",
        "partitions": "creation_time",
    }
    for spec in connector.streams():
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == (expected_window_column[spec.name],)
        for column in spec.schema:
            if isinstance(column.type, pa.TimestampType):
                assert column.type.tz == "UTC"


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("schemas", WINDOW)
    message = str(excinfo.value)
    for name in ("databases", "tables", "columns", "partitions"):
        assert name in message


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_GLUE_CATALOG_ID", "env-catalog")
    monkeypatch.setenv("BALT_AWS_GLUE_DATABASES", "a,b")
    settings = AWSGlueSettings()
    assert settings.region == "us-east-1"
    assert settings.catalog_id == "env-catalog"
    assert settings.databases == "a,b"
    for field_name, variable in (
        ("region", "BALT_AWS_GLUE_REGION"),
        ("catalog_id", "BALT_AWS_GLUE_CATALOG_ID"),
        ("databases", "BALT_AWS_GLUE_DATABASES"),
    ):
        description = AWSGlueSettings.model_fields[field_name].description
        assert description is not None and variable in description


def test_env_only_resolution_uses_region_catalog_and_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BALT_AWS_GLUE_REGION", "eu-central-1")
    monkeypatch.setenv("BALT_AWS_GLUE_CATALOG_ID", "env-catalog")
    monkeypatch.setenv("BALT_AWS_GLUE_DATABASES", "analytics")
    client = _install(monkeypatch, _catalog())
    _row_list(_connector().extract("tables", WINDOW))
    assert client.region == "eu-central-1"
    assert {kwargs["DatabaseName"] for op, kwargs in client.calls if op == "get_tables"} == {
        "analytics"
    }
    assert all(kwargs["CatalogId"] == "env-catalog" for _, kwargs in client.calls)


def test_constructor_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_GLUE_REGION", "env-region")
    monkeypatch.setenv("BALT_AWS_GLUE_CATALOG_ID", "env-catalog")
    monkeypatch.setenv("BALT_AWS_GLUE_DATABASES", "staging")
    client = _install(monkeypatch, _catalog())
    rows = _row_list(
        _connector(
            region="ctor-region", catalog_id="ctor-catalog", databases=("analytics",)
        ).extract("tables", WINDOW)
    )
    assert client.region == "ctor-region"
    assert all(kwargs["CatalogId"] == "ctor-catalog" for _, kwargs in client.calls)
    assert {kwargs["DatabaseName"] for op, kwargs in client.calls if op == "get_tables"} == {
        "analytics"
    }
    assert [row["name"] for row in rows] == ["events"]  # "archive" is out of WINDOW


def test_sdk_chain_resolves_region_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_AWS_GLUE_REGION")

    def sdk_chain_region() -> str | None:
        return "ap-south-2"

    monkeypatch.setattr("balt.connectors.aws_glue.connector._sdk_chain_region", sdk_chain_region)
    client = _install(monkeypatch, _catalog())
    _row_list(_connector().extract("databases", WINDOW))
    assert client.region == "ap-south-2"


def test_missing_region_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALT_AWS_GLUE_REGION")

    def sdk_chain_region() -> str | None:
        return None

    monkeypatch.setattr("balt.connectors.aws_glue.connector._sdk_chain_region", sdk_chain_region)
    with pytest.raises(ValueError) as excinfo:
        _connector().extract("databases", WINDOW)
    message = str(excinfo.value)
    assert "BALT_AWS_GLUE_REGION" in message
    assert "region=" in message


def test_missing_extra_names_install_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(ImportError, match=r"balt-etl\[aws-glue\]"):
        _connector().extract("databases", WINDOW)


def test_unknown_scoped_database_names_it(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch, _catalog())
    with pytest.raises(ValueError, match="ghost") as excinfo:
        _connector(databases=("ghost",)).extract("tables", WINDOW)
    assert "not found in the catalog" in str(excinfo.value)
    assert [op for op, _ in client.calls] == ["get_databases"]


# --- window semantics (2.2) -------------------------------------------------


def test_databases_stream_half_open_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeGlueClient(
        databases=[
            _database("d_0959", _utc(2026, 6, 1, 9, 59)),
            _database("d_1000", _utc(2026, 6, 1, 10, 0)),
            _database("d_1159", _utc(2026, 6, 1, 11, 59)),
            _database("d_1200", _utc(2026, 6, 1, 12, 0)),
        ]
    )
    rows = _row_list(_extract_with(monkeypatch, client, "databases", BOUNDARY_WINDOW))
    assert [row["name"] for row in rows] == ["d_1000", "d_1159"]


def test_tables_stream_half_open_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeGlueClient(
        databases=[_database("sales", _utc(2026, 1, 1, 0, 0))],
        tables={
            "sales": [
                _table("sales", "t_0959", _utc(2026, 6, 1, 9, 59)),
                _table("sales", "t_1000", _utc(2026, 6, 1, 10, 0)),
                _table("sales", "t_1159", _utc(2026, 6, 1, 11, 59)),
                _table("sales", "t_1200", _utc(2026, 6, 1, 12, 0)),
            ]
        },
    )
    rows = _row_list(_extract_with(monkeypatch, client, "tables", BOUNDARY_WINDOW))
    assert [row["name"] for row in rows] == ["t_1000", "t_1159"]


def test_columns_stream_windows_on_owning_table_update_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeGlueClient(
        databases=[_database("sales", _utc(2026, 1, 1, 0, 0))],
        tables={
            "sales": [
                _table("sales", "t_1000", _utc(2026, 6, 1, 10, 0)),
                _table("sales", "t_1200", _utc(2026, 6, 1, 12, 0)),
            ]
        },
    )
    rows = _row_list(_extract_with(monkeypatch, client, "columns", BOUNDARY_WINDOW))
    # three columns per table: two storage-descriptor columns plus one partition key
    assert len(rows) == 3
    assert {row["table_name"] for row in rows} == {"t_1000"}
    assert {row["update_time"] for row in rows} == {_utc(2026, 6, 1, 10, 0)}


def test_partitions_stream_half_open_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeGlueClient(
        databases=[_database("sales", _utc(2026, 1, 1, 0, 0))],
        tables={"sales": [_table("sales", "t", _utc(2026, 6, 1, 11, 0))]},
        partitions={
            ("sales", "t"): [
                _partition(["0959"], _utc(2026, 6, 1, 9, 59)),
                _partition(["1000"], _utc(2026, 6, 1, 10, 0)),
                _partition(["1159"], _utc(2026, 6, 1, 11, 59)),
                _partition(["1200"], _utc(2026, 6, 1, 12, 0)),
            ]
        },
    )
    rows = _row_list(_extract_with(monkeypatch, client, "partitions", BOUNDARY_WINDOW))
    assert [row["partition_values"] for row in rows] == ['["1000"]', '["1159"]']


def test_historical_window_is_independent_of_now(monkeypatch: pytest.MonkeyPatch) -> None:
    historical = ExtractWindow(
        start=datetime(2025, 10, 1, tzinfo=UTC),
        end=datetime(2025, 12, 1, tzinfo=UTC),
    )
    rows = _row_list(_extract_with(monkeypatch, _catalog(), "tables", historical))
    assert [row["name"] for row in rows] == ["archive"]


def test_iso_string_timestamps_are_parsed(monkeypatch: pytest.MonkeyPatch) -> None:
    table = _table("analytics", "events", _utc(2026, 1, 1, 0, 25))
    table["UpdateTime"] = "2026-01-01T00:25:00+00:00"
    client = FakeGlueClient(
        databases=[_database("analytics", _utc(2026, 1, 1, 0, 0))],
        tables={"analytics": [table]},
    )
    rows = _row_list(_extract_with(monkeypatch, client, "tables"))
    assert rows[0]["update_time"] == _utc(2026, 1, 1, 0, 25)


# --- pagination, fan-out, scoping, read-only (2.2) --------------------------


def test_next_token_pagination_preserves_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch, _catalog(page_size=1))
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == CANONICAL_COUNTS
    # at page_size=1 every list op must follow NextToken to reach those counts
    for operation in ("get_databases", "get_tables", "get_partitions"):
        assert any(op == operation and "NextToken" in kwargs for op, kwargs in client.calls)


def test_partitions_fan_out_across_tables_and_databases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _install(monkeypatch, _catalog())
    rows = _row_list(_connector().extract("partitions", WINDOW))
    queried = {
        (kwargs["DatabaseName"], kwargs["TableName"])
        for op, kwargs in client.calls
        if op == "get_partitions"
    }
    # "archive" is queried too even though its update_time is outside the window
    assert queried == {("analytics", "events"), ("analytics", "archive"), ("staging", "raw_events")}
    assert len(rows) == CANONICAL_COUNTS["partitions"]


def test_constructor_databases_scope_limits_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch, _catalog())
    connector = AWSGlueConnector(databases=("analytics",))
    rows = _row_list(connector.extract("partitions", WINDOW))
    assert {kwargs["DatabaseName"] for op, kwargs in client.calls if op == "get_tables"} == {
        "analytics"
    }
    queried = {
        (kwargs["DatabaseName"], kwargs["TableName"])
        for op, kwargs in client.calls
        if op == "get_partitions"
    }
    assert queried == {("analytics", "events"), ("analytics", "archive")}  # scoped fan-out
    assert [row["table_name"] for row in rows] == ["events"]  # "archive" partition out of WINDOW
    database_rows = _row_list(connector.extract("databases", WINDOW))
    assert [row["name"] for row in database_rows] == ["analytics"]


def test_env_databases_scope_limits_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_GLUE_DATABASES", "staging")
    client = _install(monkeypatch, _catalog())
    rows = _row_list(_connector().extract("tables", WINDOW))
    assert {kwargs["DatabaseName"] for op, kwargs in client.calls if op == "get_tables"} == {
        "staging"
    }
    assert [row["name"] for row in rows] == ["raw_events"]


def test_only_read_operations_called(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _install(monkeypatch, _catalog())
    connector = _connector()
    for spec in connector.streams():
        _row_list(connector.extract(spec.name, WINDOW))
    operations = {operation for operation, _ in client.calls}
    assert operations == {"get_databases", "get_tables", "get_partitions"}
    assert all(operation.startswith("get_") for operation in operations)


# --- projection and schema drift (2.3) --------------------------------------


def test_extra_api_fields_never_widen_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    table = _table("analytics", "events", _utc(2026, 1, 1, 0, 20))
    table["Federated"] = "yes"
    table["CreatedBy"] = "someone"
    table["StorageDescriptor"]["Compressed"] = True
    client = FakeGlueClient(
        databases=[_database("analytics", _utc(2026, 1, 1, 0, 0), Comment="extra")],
        tables={"analytics": [table]},
    )
    batches = _extract_with(monkeypatch, client, "tables")
    assert batches, "expected at least one batch"
    assert all(batch.schema.equals(TABLES_SPEC.schema, check_metadata=False) for batch in batches)
    assert set(batches[0].to_pylist()[0]) == set(TABLES_SPEC.schema.names)


def test_declared_field_absent_from_every_row_raises_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = _table("analytics", "events", _utc(2026, 1, 1, 0, 20))
    raw = _table("analytics", "raw_events", _utc(2026, 1, 1, 0, 50))
    del events["TableType"]
    del raw["TableType"]
    _install(
        monkeypatch,
        FakeGlueClient(
            databases=[_database("analytics", _utc(2026, 1, 1, 0, 0))],
            tables={"analytics": [events, raw]},
        ),
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="table_type") as excinfo:
        emitted.extend(_connector().extract("tables", WINDOW))
    assert "'tables'" in str(excinfo.value)
    assert emitted == []  # raises eagerly: zero batches emitted


def test_per_row_optional_key_emits_null(monkeypatch: pytest.MonkeyPatch) -> None:
    sparse = _table("analytics", "sparse", _utc(2026, 1, 1, 0, 40))
    del sparse["Description"]
    client = FakeGlueClient(
        databases=[_database("analytics", _utc(2026, 1, 1, 0, 0))],
        tables={"analytics": [_table("analytics", "events", _utc(2026, 1, 1, 0, 20)), sparse]},
    )
    rows = _row_list(_extract_with(monkeypatch, client, "tables"))
    by_name = {row["name"]: row for row in rows}
    assert by_name["sparse"]["description"] is None
    assert by_name["events"]["description"] is not None


def test_shuffled_source_order_yields_identical_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database_a = _database("alpha_db", _utc(2026, 1, 1, 0, 0))
    database_b = _database("beta_db", _utc(2026, 1, 1, 0, 1))
    table_one = _table("alpha_db", "t1", _utc(2026, 1, 1, 0, 5))
    table_two = _table("alpha_db", "t2", _utc(2026, 1, 1, 0, 15))
    table_three = _table("beta_db", "t3", _utc(2026, 1, 1, 0, 25))
    forward = _extract_with(
        monkeypatch,
        FakeGlueClient(
            databases=[database_a, database_b],
            tables={"alpha_db": [table_one, table_two], "beta_db": [table_three]},
        ),
        "tables",
    )
    reversed_batches = _extract_with(
        monkeypatch,
        FakeGlueClient(
            databases=[database_b, database_a],
            tables={"beta_db": [table_three], "alpha_db": [table_two, table_one]},
        ),
        "tables",
    )
    assert pa.Table.from_batches(forward).equals(pa.Table.from_batches(reversed_batches))
    assert [row["name"] for row in _row_list(forward)] == ["t1", "t2", "t3"]


def test_batching_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("balt.connectors.aws_glue.connector._BATCH_ROWS", 2)
    batches = _extract_with(monkeypatch, _catalog(), "columns")
    assert len(batches) == 3  # 6 rows at 2 rows per emitted batch
    assert sum(batch.num_rows for batch in batches) == 6
    assert all(batch.schema.equals(COLUMNS_SPEC.schema, check_metadata=False) for batch in batches)


# --- failure translation (2.1, case 4) --------------------------------------


def test_api_failure_raises_chained_connection_error_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = ClientError(
        "An error occurred (AccessDeniedException) when calling the GetDatabases "
        "operation: User is not authorized"
    )
    _install(monkeypatch, _catalog(failures={"get_databases": error}))
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="aws-glue get_databases failed") as excinfo:
        emitted.extend(_connector().extract("databases", WINDOW))
    assert emitted == []
    assert excinfo.value.__cause__ is error


def test_malformed_payload_raises_value_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _catalog(malformed="get_databases"))
    with pytest.raises(ValueError, match="malformed payload") as excinfo:
        list(_connector().extract("databases", WINDOW))
    assert "get_databases" in str(excinfo.value)


# --- contract acceptance (five mandated cases) ------------------------------


def test_populated_window_matches_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _catalog())
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == CANONICAL_COUNTS


def test_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    older_than_catalog = ExtractWindow(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
    )
    _install(monkeypatch, _catalog())
    counts = assert_connector_contract(_connector(), older_than_catalog)
    assert counts == {spec.name: 0 for spec in _connector().streams()}


def test_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, _catalog())
    connector = _connector()
    first = list(connector.extract("partitions", WINDOW))
    second = list(connector.extract("partitions", WINDOW))
    assert pa.Table.from_batches(first).equals(pa.Table.from_batches(second))
    first_tables = list(connector.extract("tables", WINDOW))
    second_tables = list(connector.extract("tables", WINDOW))
    assert pa.Table.from_batches(first_tables).equals(pa.Table.from_batches(second_tables))
