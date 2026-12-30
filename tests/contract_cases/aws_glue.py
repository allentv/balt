"""Contract case for AWSGlueConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AWSGlueConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AWSGlueConnector over a fake Glue client (canonical window).

    Serves one fully-populated database, table, column set, and partition
    inside the canonical window 2026-01-01T00:00Z → 2026-01-01T01:00Z, with
    every declared field present so the connector's drift check passes.
    """
    from datetime import UTC, datetime

    from balt.connectors.aws_glue import AWSGlueConnector

    monkeypatch.delenv("BALT_AWS_GLUE_DATABASES", raising=False)
    monkeypatch.setenv("BALT_AWS_GLUE_REGION", "us-east-1")
    monkeypatch.setenv("BALT_AWS_GLUE_CATALOG_ID", "123456789012")

    database = {
        "Name": "analytics",
        "Description": "gate database",
        "LocationUri": "s3://example-bucket/analytics/",
        "Parameters": {"team": "data-eng"},
        "CatalogId": "123456789012",
        "CreateTime": datetime(2026, 1, 1, 0, 10, tzinfo=UTC),
    }
    table = {
        "Name": "events",
        "DatabaseName": "analytics",
        "Description": "gate table",
        "Owner": "123456789012",
        "Parameters": {"classification": "parquet"},
        "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {
            "Location": "s3://example-bucket/analytics/events/",
            "Columns": [
                {"Name": "id", "Type": "string", "Comment": "primary key"},
                {"Name": "ts", "Type": "timestamp"},
            ],
        },
        "PartitionKeys": [{"Name": "dt", "Type": "string", "Comment": "partition key"}],
        "CreateTime": datetime(2026, 1, 1, 0, tzinfo=UTC),
        "UpdateTime": datetime(2026, 1, 1, 0, 20, tzinfo=UTC),
        "LastAccessTime": datetime(2026, 1, 1, 0, 20, tzinfo=UTC),
        "LastAnalyzedTime": datetime(2026, 1, 1, 0, 20, tzinfo=UTC),
    }
    partition = {
        "Values": ["2026-01-01"],
        "StorageDescriptor": {"Location": "s3://example-bucket/analytics/events/dt=2026-01-01/"},
        "Parameters": {"classification": "parquet"},
        "CreationTime": datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
        "LastAccessTime": datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
        "LastAnalyzedTime": datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
    }

    class _Client:
        def get_databases(self, **kwargs: object) -> dict[str, object]:
            return {"DatabaseList": [database]}

        def get_tables(self, **kwargs: object) -> dict[str, object]:
            return {"TableList": [table]}

        def get_partitions(self, **kwargs: object) -> dict[str, object]:
            return {"Partitions": [partition]}

    def _fake_client(region: str) -> _Client:
        return _Client()

    monkeypatch.setattr("balt.connectors.aws_glue.connector._client", _fake_client)
    return AWSGlueConnector()
