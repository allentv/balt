"""Contract gate: every connector shipped under ``src/balt`` passes the harness.

Discovery is structural per SPEC 2.1 — any class *defined* under ``balt``
(excluding ``balt.writers``, which is never a connector) that declares callable
``streams()`` and ``extract()`` is treated as a connector implementation.
Imports are kept out of it: a re-exported class is attributed to its defining
module, so each connector is collected exactly once regardless of where it
lives in the package.

Each discovered connector is built with no arguments — or, when it takes
constructor configuration, through a small factory entry in ``_FACTORIES``
below, so fixtures and mocked drivers stay in test code — and validated with
``assert_connector_contract`` against a canonical UTC window. This gate proves
no shipped connector can dodge the harness; the per-connector five-case suite
(mocked drivers/CLI, idempotent rerun, error paths, schema drift) remains the
behavior-level check in each connector's own test module.
"""

import importlib
import inspect
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

import balt
from balt.connectors.bigquery import BigQueryConnector, BigQueryStream
from balt.connectors.iceberg import IcebergConnector, IcebergStream
from balt.connectors.mysql import MySQLConnector, MySQLStream
from balt.connectors.neo4j import Neo4jConnector, Neo4jStream
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.connectors.redshift import RedshiftConnector, RedshiftStream
from balt.connectors.sqlserver import SqlServerConnector, SqlServerStream
from balt.connectors.valkey import ValkeyConnector, ValkeyStream
from balt.contracts import Connector, ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

CANONICAL_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)


def _shipped_module_names() -> list[str]:
    """Module dotted-names for every ``.py`` file shipped inside ``balt``."""
    assert balt.__file__ is not None  # package always has a file
    root = Path(balt.__file__).parent
    names: list[str] = []
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if parts and parts[-1] == "__init__":
            parts = parts[:-1]
        names.append("balt." + ".".join(parts) if parts else "balt")
    return names


def _discover_connectors() -> list[type]:
    """Connector classes defined anywhere under ``balt`` (structural SPEC 2.1)."""
    connectors: list[type] = []
    for module_name in _shipped_module_names():
        if module_name.startswith("balt.writers"):
            continue  # destination SDKs live there; writers are not connectors
        module = importlib.import_module(module_name)
        for _attr, candidate in inspect.getmembers(module, inspect.isclass):
            if not isinstance(candidate, type):
                continue
            if candidate.__module__ != module_name or getattr(candidate, "_is_protocol", False):
                continue  # re-exports and protocols are not implementations
            if callable(getattr(candidate, "streams", None)) and callable(
                getattr(candidate, "extract", None)
            ):
                connectors.append(candidate)
    return connectors


_CONNECTORS = _discover_connectors()
_PARAMS = (
    [pytest.param(cls, id=cls.__name__) for cls in _CONNECTORS]
    if _CONNECTORS
    else [
        pytest.param(None, marks=pytest.mark.skip(reason="no connector classes under src/balt yet"))
    ]
)


def _postgres_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured PostgresConnector over a fake driver (one spec-exact row)."""
    import psycopg

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Cursor:
        def __init__(self) -> None:
            self._rows = list(rows)

        def execute(self, query: object, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[dict[str, object]]:
            chunk, self._rows = self._rows[:size], self._rows[size:]
            return chunk

        def close(self) -> None:
            pass

    class _Connection:
        row_factory: object = None

        def cursor(self, name: str | None = None) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def connect(dsn: str) -> _Connection:
        return _Connection()

    monkeypatch.setattr(psycopg, "connect", connect)
    return PostgresConnector(
        "postgres://gate",
        streams=(PostgresStream(spec=spec, relation="public.events", time_column="event_ts"),),
    )


def _redshift_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured RedshiftConnector over a fake driver (one spec-exact row)."""
    import psycopg

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Cursor:
        def __init__(self) -> None:
            self._rows = list(rows)

        def execute(self, query: object, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[dict[str, object]]:
            chunk, self._rows = self._rows[:size], self._rows[size:]
            return chunk

        def close(self) -> None:
            pass

    class _Connection:
        row_factory: object = None

        def cursor(self, name: str | None = None) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def connect(dsn: str) -> _Connection:
        return _Connection()

    monkeypatch.setattr(psycopg, "connect", connect)
    return RedshiftConnector(
        "redshift://gate",
        streams=(RedshiftStream(spec=spec, relation="public.events", time_column="event_ts"),),
    )


def _bigquery_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured BigQueryConnector over a fake client (one spec-exact row)."""
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Job:
        def result(self) -> object:
            return iter(rows)

    class _Client:
        def query(self, query: str, job_config: object | None = None) -> _Job:
            return _Job()

    return BigQueryConnector(
        "gate-project",
        streams=(BigQueryStream(spec=spec, table="public.events", time_column="event_ts"),),
        client_factory=lambda project, location: _Client(),
    )


def _mysql_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured MySQLConnector over a fake driver (one spec-exact row)."""
    import pymysql

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Cursor:
        def __init__(self) -> None:
            self._rows = list(rows)

        def execute(self, query: str, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[dict[str, object]]:
            chunk, self._rows = self._rows[:size], self._rows[size:]
            return chunk

        def close(self) -> None:
            pass

    class _Connection:
        def cursor(self) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def connect(**kwargs: object) -> _Connection:
        return _Connection()

    monkeypatch.setattr(pymysql, "connect", connect)
    return MySQLConnector(
        "mysql://gate",
        streams=(MySQLStream(spec=spec, relation="public.events", time_column="event_ts"),),
    )


def _neo4j_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured Neo4jConnector over a fake driver (one spec-exact row)."""
    from neo4j import GraphDatabase

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Record:
        def __init__(self, data: dict[str, object]) -> None:
            self._data = data

        def data(self) -> dict[str, object]:
            return self._data

    class _Result:
        def __init__(self, records: list[_Record]) -> None:
            self._records = records

        def single(self) -> _Record:
            return self._records[0]

        def __iter__(self):
            return iter(self._records)

    class _Session:
        def __enter__(self):
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def run(self, query: str, parameters: dict[str, object] | None = None) -> _Result:
            # first call is the validation query, second the main projection
            if not hasattr(self, "_calls"):
                self._calls = 0
            self._calls += 1
            if self._calls == 1:
                return _Result([_Record({"bad": 0, "missing": []})])
            return _Result([_Record(row) for row in rows])

    class _Driver:
        def __enter__(self):
            return self

        def __exit__(self, *exc: object) -> None:
            pass

        def session(self) -> _Session:
            return _Session()

    def driver(uri: str, auth: object = None) -> _Driver:
        return _Driver()

    monkeypatch.setattr(GraphDatabase, "driver", driver, raising=False)
    return Neo4jConnector(
        "bolt://gate",
        ("gate-user", "gate-pw"),
        streams=(Neo4jStream(spec=spec, label="Event", time_property="event_ts"),),
    )


def _sqlserver_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SqlServerConnector over a fake driver (one spec-exact row)."""
    import pytds

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]

    class _Cursor:
        def __init__(self) -> None:
            self._rows = list(rows)

        def execute(self, query: str, params: object = None) -> None:
            pass  # the gate does not inspect the SQL

        def fetchmany(self, size: int) -> list[dict[str, object]]:
            chunk, self._rows = self._rows[:size], self._rows[size:]
            return chunk

        def close(self) -> None:
            pass

    class _Connection:
        def cursor(self) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def connect(**kwargs: object) -> _Connection:
        return _Connection()

    monkeypatch.setattr(pytds, "connect", connect)
    return SqlServerConnector(
        "sqlserver://gate-user:gate-pw@fake-host",
        streams=(SqlServerStream(spec=spec, relation="dbo.events", time_column="event_ts"),),
    )


def _iceberg_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured IcebergConnector over a fake catalog (one spec-exact row)."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, TimestamptzType

    import balt.connectors.iceberg.connector as iceberg_connector

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )
    rows: list[dict[str, object]] = [
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC)}
    ]
    source_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "event_ts", TimestamptzType(), required=False),
    )

    class _Scan:
        def to_arrow(self) -> object:
            return pa.Table.from_pylist(rows, schema=spec.schema)

    class _Table:
        def schema(self) -> Schema:
            return source_schema

        def scan(self, **kwargs: object) -> _Scan:
            return _Scan()

    class _Catalog:
        def load_table(self, identifier: str) -> _Table:
            return _Table()

    def load(name: str, config: dict[str, str]) -> _Catalog:
        return _Catalog()

    monkeypatch.setattr(iceberg_connector, "_load_catalog", load)
    return IcebergConnector(
        "gate-catalog",
        streams=(IcebergStream(spec=spec, table="public.events", time_column="event_ts"),),
    )


def _zuora_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ZuoraConnector: env credentials and a fake transport (one row)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.zuora import ZuoraConnector

    monkeypatch.setenv("BALT_ZUORA_CLIENT_ID", "gate-client-id")
    monkeypatch.setenv("BALT_ZUORA_CLIENT_SECRET", "gate-client-secret")
    monkeypatch.setenv("BALT_ZUORA_HOST", "https://gate.zuora.test")

    token = b'{"access_token": "gate-token"}'
    pages = [
        json.dumps(
            {
                "success": True,
                "data": [
                    {
                        "id": "inv-gate",
                        "invoiceNumber": "INV-GATE",
                        "accountId": "acct-gate",
                        "status": "Posted",
                        "invoiceDate": "2026-01-01",
                        "dueDate": "2026-01-15",
                        "amount": 10.0,
                        "updatedDate": "2026-01-01T00:30:00+00:00",
                    }
                ],
            }
        ).encode()
    ]

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if url.endswith("/oauth/token"):
            return token
        return pages.pop(0)

    return ZuoraConnector(transport=transport)


def _jira_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured JiraConnector: env credentials and a fake transport (one issue)."""
    import json

    from balt.connectors.jira import JiraConnector

    monkeypatch.setenv("BALT_JIRA_BASE_URL", "https://gate.atlassian.net")
    monkeypatch.setenv("BALT_JIRA_EMAIL", "gate@example.com")
    monkeypatch.setenv("BALT_JIRA_API_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "issues": [
                {
                    "id": "10001",
                    "key": "GATE-1",
                    "fields": {
                        "summary": "Gate issue",
                        "issuetype": {"name": "Task"},
                        "status": {"name": "In Progress"},
                        "priority": {"name": "Medium"},
                        "assignee": {"displayName": "Pat Example"},
                        "reporter": {"displayName": "Sam Example"},
                        "resolution": None,
                        "created": "2026-01-01T00:15:00.000+0000",
                        "updated": "2026-01-01T00:30:00.000+0000",
                    },
                }
            ],
            "isLast": True,
        }
    )

    def transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
        return 200, payload

    return JiraConnector(transport=transport)


def _fireworks_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured FireworksConnector: env credentials and a fake transport."""
    import json
    import urllib.parse
    from collections.abc import Mapping

    from balt.connectors.fireworks import FireworksConnector

    monkeypatch.setenv("BALT_FIREWORKS_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_FIREWORKS_ACCOUNT_ID", "gate-account")

    payloads = {
        "SERVERLESS": {
            "serverlessCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {"model_name": "gate-model", "api_key_id": "gate-key-id"},
                    "promptTokens": "100",
                    "completionTokens": "20",
                    "cachedPromptTokens": "10",
                    "uncachedPromptTokens": "90",
                    "costNanoUsd": 1.5,
                }
            ]
        },
        "DEDICATED_DEPLOYMENT": {
            "dedicatedCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {
                        "deployment_name": "gate-deployment",
                        "accelerator_type": "NVIDIA_H100_80GB",
                    },
                    "baseModel": "gate-base-model",
                    "acceleratorSeconds": "3600",
                }
            ]
        },
        "TRAINING": {
            "trainingCosts": [
                {
                    "startTime": "2026-01-01T00:00:00Z",
                    "group": {
                        "job_id": "gate-job",
                        "training_session_id": "gate-session",
                        "job_type": "sft",
                        "base_model": "gate-base-model",
                    },
                    "usageType": "SUPERVISED_FINE_TUNING_USAGE",
                    "tokens": "5000",
                    "acceleratorSeconds": "0",
                }
            ]
        },
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        usage_type = query.get("usageType", [""])[0]
        return 200, json.dumps(payloads.get(usage_type, {})).encode()

    return FireworksConnector(transport=transport)


def _buildkite_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured BuildkiteConnector: env credentials and a fake transport (one row)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.buildkite import BuildkiteConnector
    from balt.connectors.buildkite.connector import TransportResponse

    monkeypatch.setenv("BALT_BUILDKITE_API_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_BUILDKITE_ORG_SLUG", "gate-org")

    build = {
        "id": "00000000-0000-0000-0000-000000000001",
        "number": "1",
        "state": "passed",
        "message": "gate build",
        "web_url": "https://buildkite.example.com/gate-org/builds/1",
        "branch": "main",
        "sha": "0123456789abcdef0123456789abcdef01234567",
        "created_at": "2026-01-01T00:30:00.000Z",
        "started_at": "2026-01-01T00:30:00.000Z",
        "finished_at": "2026-01-01T00:30:00.000Z",
        "pipeline": {"slug": "gate-pipeline"},
        "creator": {"name": "Gate User", "email": "gate@example.com"},
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(body=json.dumps([build]).encode())

    return BuildkiteConnector(transport=transport)


def _slack_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SlackConnector: env credentials and a fake transport (one message)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.slack import SlackConnector

    monkeypatch.setenv("BALT_SLACK_BOT_TOKEN", "gate-bot-token")

    ts = f"{datetime(2026, 1, 1, 0, 2, 30, tzinfo=UTC).timestamp():.6f}"
    body = json.dumps(
        {
            "ok": True,
            "messages": [
                {"type": "message", "ts": ts, "user": "U0EXAMPLE", "text": "gate message"}
            ],
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str]) -> bytes:
        return body

    return SlackConnector(channels={"events": "C0EXAMPLE"}, transport=transport)


def _hubspot_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured HubSpotConnector: env token and a fake transport (one contact)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.hubspot import HubSpotConnector

    monkeypatch.setenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "total": 1,
            "results": [
                {
                    "id": "contact-gate",
                    "properties": {
                        "email": "gate@example.test",
                        "firstname": "Gate",
                        "lastname": "Contact",
                        "lifecyclestage": "lead",
                        "createdate": str(
                            round(
                                datetime(2026, 1, 1, 0, 10, tzinfo=UTC).timestamp()
                                * 1000
                            )
                        ),
                        "lastmodifieddate": str(
                            round(
                                datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp()
                                * 1000
                            )
                        ),
                    },
                }
            ],
        }
    ).encode()

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        return payload

    return HubSpotConnector(transport=transport)


def _facebook_ads_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured FacebookAdsConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping
    from urllib.parse import parse_qs, urlsplit

    from balt.connectors.facebook_ads import FacebookAdsConnector

    monkeypatch.setenv("BALT_FACEBOOK_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_FACEBOOK_AD_ACCOUNT_ID", "gate-account")

    rows = {
        "campaign": [
            {
                "campaign_id": "gate-campaign",
                "campaign_name": "Gate Campaign",
                "date_start": "2026-01-01",
                "impressions": "10",
                "clicks": "1",
                "spend": "1.5",
            }
        ],
        "ad": [
            {
                "ad_id": "gate-ad",
                "ad_name": "Gate Ad",
                "campaign_id": "gate-campaign",
                "date_start": "2026-01-01",
                "impressions": "5",
                "clicks": "1",
                "spend": "0.5",
            }
        ],
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        level = parse_qs(urlsplit(url).query)["level"][0]
        return 200, json.dumps({"data": rows[level]}).encode()

    return FacebookAdsConnector(transport=transport)


def _gong_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GongConnector: env credentials and a fake transport (one call)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.gong import GongConnector, TransportResponse

    monkeypatch.setenv("BALT_GONG_BASE_URL", "https://gate.api.gong.io")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY", "gate-access-key")
    monkeypatch.setenv("BALT_GONG_ACCESS_KEY_SECRET", "gate-access-key-secret")

    call = {
        "id": "7782342274025937895",
        "title": "Gate call",
        "started": "2026-01-01T00:30:00+00:00",
        "scheduled": "2026-01-01T00:00:00+00:00",
        "duration": 460,
        "primaryUserId": "234599484848423",
        "direction": "Inbound",
        "system": "Zoom",
        "scope": "External",
        "media": "Video",
        "language": "eng",
        "workspaceId": "623457276584334",
    }
    payload = json.dumps(
        {"requestId": "req-gate", "records": {"totalRecords": 1}, "calls": [call]}
    )

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=payload)

    return GongConnector(transport=transport)


def _github_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GitHubConnector: env credentials and a fake transport (one issue)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.github import GitHubConnector
    from balt.connectors.github.connector import TransportResponse

    monkeypatch.setenv("BALT_GITHUB_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_GITHUB_REPOSITORY", "gate-org/gate-repo")

    issue = {
        "id": 1,
        "number": 1,
        "title": "Gate issue",
        "state": "open",
        "state_reason": None,
        "body": "Sanitized gate issue body",
        "user": {"login": "gate-user", "id": 1},
        "labels": [{"id": 1, "name": "bug", "color": "d73a4a"}],
        "assignees": [{"login": "gate-user", "id": 1}],
        "comments": 0,
        "created_at": "2026-01-01T00:10:00Z",
        "updated_at": "2026-01-01T00:30:00Z",
        "closed_at": None,
        "html_url": "https://github.com/gate-org/gate-repo/issues/1",
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(body=json.dumps([issue]).encode())

    return GitHubConnector(transport=transport)


def _ashby_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AshbyConnector: env credentials and a fake transport (one row each)."""
    import json
    from typing import Any

    from balt.connectors.ashby import AshbyConnector

    monkeypatch.setenv("BALT_ASHBY_API_KEY", "gate-api-key")

    application: dict[str, Any] = {
        "id": "00000000-0000-4000-8000-0000000000a1",
        "createdAt": "2026-01-01T00:10:00.000Z",
        "updatedAt": "2026-01-01T00:30:00.000Z",
        "status": "Active",
        "candidate": {
            "id": "00000000-0000-4000-8000-0000000000c1",
            "name": "Gate Candidate",
            "primaryEmailAddress": {"value": "gate@example.com", "type": "Personal"},
        },
        "currentInterviewStage": {
            "id": "00000000-0000-4000-8000-0000000000s1",
            "title": "Application Review",
        },
        "job": {"id": "00000000-0000-4000-8000-0000000000j1", "title": "Gate Role"},
        "archivedAt": None,
        "archiveReason": None,
        "source": None,
        "customFields": [],
    }
    schedule: dict[str, Any] = {
        "id": "00000000-0000-4000-8000-0000000000e1",
        "status": "Scheduled",
        "applicationId": "00000000-0000-4000-8000-0000000000a1",
        "interviewStageId": "00000000-0000-4000-8000-0000000000s1",
        "createdAt": "2026-01-01T00:20:00.000Z",
        "updatedAt": "2026-01-01T00:40:00.000Z",
        "interviewEvents": [
            {
                "id": "00000000-0000-4000-8000-0000000000e9",
                "startTime": "2026-01-01T00:45:00.000Z",
                "endTime": "2026-01-01T00:55:00.000Z",
            }
        ],
    }
    payloads = {
        "application.list": json.dumps(
            {"success": True, "results": [application], "moreDataAvailable": False}
        ),
        "interviewSchedule.list": json.dumps(
            {"success": True, "results": [schedule], "moreDataAvailable": False}
        ),
    }

    def transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        return 200, payloads[url.rsplit("/", 1)[-1]]

    return AshbyConnector(transport=transport)


def _typeform_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured TypeformConnector: env credentials and a fake transport (one response)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.typeform import TypeformConnector

    monkeypatch.setenv("BALT_TYPEFORM_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "total_items": 1,
            "page_count": 1,
            "items": [
                {
                    "token": "gate-response-token",
                    "response_id": "gate-response",
                    "submitted_at": "2026-01-01T00:30:00Z",
                    "landed_at": "2026-01-01T00:29:30Z",
                    "answers": [
                        {
                            "field": {"id": "q1", "type": "short_text"},
                            "type": "text",
                            "text": "gate",
                        }
                    ],
                }
            ],
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        return 200, payload

    return TypeformConnector(forms={"responses": "form-gate"}, transport=transport)


def _salesforce_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SalesforceConnector: env credentials and a fake transport (one record)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.salesforce import SalesforceConnector

    monkeypatch.setenv("BALT_SALESFORCE_INSTANCE_URL", "https://gate.salesforce.test")
    monkeypatch.setenv("BALT_SALESFORCE_ACCESS_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "done": True,
            "records": [
                {
                    "attributes": {
                        "type": "Account",
                        "url": "/services/data/v68.0/sobjects/Account/001000000000001",
                    },
                    "Id": "001000000000001",
                    "CreatedDate": "2026-01-01T00:30:00.000Z",
                    "LastModifiedDate": "2026-01-01T00:30:00.000Z",
                }
            ],
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        return 200, payload

    return SalesforceConnector(objects={"accounts": "Account"}, transport=transport)


def _google_ads_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleAdsConnector: env credentials and a fake transport (one row)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_ads import GoogleAdsConnector

    monkeypatch.setenv("BALT_GOOGLE_ADS_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_GOOGLE_ADS_CUSTOMER_ID", "[PHONE]")

    payload = json.dumps(
        [
            {
                "results": [
                    {
                        "campaign": {
                            "id": "1001",
                            "name": "Gate campaign",
                            "status": "ENABLED",
                        },
                        "segments": {"date": "2026-01-01"},
                        "metrics": {
                            "impressions": "10",
                            "clicks": "2",
                            "cost_micros": "1500000",
                        },
                    }
                ]
            }
        ]
    ).encode()

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        return payload

    return GoogleAdsConnector(transport=transport)


def _safetyculture_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SafetyCultureConnector: env token and a fake transport (one inspection)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.safetyculture import SafetyCultureConnector
    from balt.connectors.safetyculture.connector import TransportResponse

    monkeypatch.setenv("BALT_SAFETYCULTURE_API_TOKEN", "gate-token")

    body = json.dumps(
        {
            "metadata": {"next_page": None, "remaining_records": 0},
            "data": [
                {
                    "id": "audit-gate",
                    "name": "Gate inspection",
                    "archived": False,
                    "owner_id": "user-owner",
                    "owner_name": "Pat Owner",
                    "author_id": "user-author",
                    "author_name": "Sam Author",
                    "template_id": "template-gate",
                    "template_name": "Gate template",
                    "score": 9.0,
                    "max_score": 10.0,
                    "score_percentage": 90.0,
                    "duration": 600,
                    "created_at": "2026-01-01T00:10:00.000Z",
                    "modified_at": "2026-01-01T00:30:00.000Z",
                    "date_completed": "2026-01-01T00:40:00.000Z",
                    "conducted_on": "2026-01-01T00:15:00.000Z",
                    "location": "Gate site",
                }
            ],
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=body)

    return SafetyCultureConnector(transport=transport)


def _google_search_console_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleSearchConsoleConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_search_console import GoogleSearchConsoleConnector

    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL", "sc-domain:example.test")
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "rows": [
                {
                    "keys": [
                        "2026-01-01",
                        "gate query",
                        "https://example.test/",
                        "USA",
                        "DESKTOP",
                    ],
                    "clicks": 3.0,
                    "impressions": 40.0,
                    "ctr": 0.075,
                    "position": 5.5,
                }
            ]
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> bytes:
        return payload

    return GoogleSearchConsoleConnector(transport=transport)


def _intercom_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured IntercomConnector: env credentials and a fake transport (one conversation)."""
    import json

    from balt.connectors.intercom import IntercomConnector

    monkeypatch.setenv("BALT_INTERCOM_ACCESS_TOKEN", "gate-token")

    now = int(datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp())
    conversation = {
        "type": "conversation",
        "id": "gate-1",
        "created_at": now - 60,
        "updated_at": now,
        "waiting_since": None,
        "snoozed_until": None,
        "open": False,
        "state": "closed",
        "read": True,
        "priority": "none",
        "title": "Gate conversation",
        "admin_assignee_id": 0,
        "team_assignee_id": 0,
        "source": {"type": "email"},
        "contacts": {
            "type": "contact.list",
            "contacts": [{"type": "contact", "id": "gate-contact"}],
        },
    }
    payload = json.dumps(
        {
            "type": "conversation.list",
            "pages": {"type": "pages", "page": 1, "per_page": 150},
            "total_count": 1,
            "conversations": [conversation],
        }
    )

    def transport(url: str, headers: dict[str, str], body: str) -> tuple[int, str]:
        return 200, payload

    return IntercomConnector(transport=transport)


def _hibob_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured HiBobConnector: env credentials and a fake transport (one change)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.hibob import HiBobConnector

    monkeypatch.setenv("BALT_HIBOB_SERVICE_USER_ID", "gate-user")
    monkeypatch.setenv("BALT_HIBOB_SERVICE_TOKEN", "gate-token")

    change: dict[str, object] = {
        "changeType": "Created",
        "requestId": 42017707,
        "originalRequestId": None,
        "previousRequestId": None,
        "changeReason": "",
        "employeeId": "2834366722494955760",
        "employeeDisplayName": "Gate User",
        "employeeEmail": "gate@example.com",
        "policyTypeDisplayName": "Holiday",
        "type": "specificHoursDayDurations",
        "durationUnit": "hours",
        "totalDuration": 1.0,
        "totalCost": 1.0,
        "startDate": "2026-01-01",
        "endDate": "2026-01-01",
        "timeZone": "Europe/London",
        "visibility": "Public",
        "createdOn": "2026-01-01T00:30:00",
        "durations": [],
    }
    payload = json.dumps({"changes": [change]}).encode()

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        return payload

    return HiBobConnector(transport=transport)


def _x_ads_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured XAdsConnector: env credentials and a fake transport (one bucket)."""
    import json
    from collections.abc import Mapping
    from urllib.parse import parse_qs, urlparse

    from balt.connectors.x_ads import TransportResponse, XAdsConnector

    monkeypatch.setenv("BALT_X_ADS_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_X_ADS_ACCOUNT_ID", "gate-account")

    discovery_ids = {"CAMPAIGN": ["gate-campaign"], "PROMOTED_TWEET": ["gate-promoted-tweet"]}
    metrics = {
        "impressions": [100],
        "clicks": [5],
        "engagements": [12],
        "billed_charge_local_micro": [250000],
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if parsed.path.endswith("/active_entities"):
            ids = discovery_ids.get(query["entity"][0], [])
            body: object = {"data": [{"entity_id": entity_id} for entity_id in ids]}
        else:
            entity_ids = query["entity_ids"][0].split(",")
            body = {
                "data": [
                    {"id": entity_id, "id_data": [{"segment": None, "metrics": metrics}]}
                    for entity_id in entity_ids
                ]
            }
        return TransportResponse(status=200, body=json.dumps(body).encode())

    return XAdsConnector(transport=transport)


def _google_play_console_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GooglePlayConsoleConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_play_console import GooglePlayConsoleConnector

    monkeypatch.setenv("BALT_GOOGLE_PLAY_PACKAGE_NAME", "com.gate.app")
    monkeypatch.setenv("BALT_GOOGLE_PLAY_ACCESS_TOKEN", "gate-token")

    dimensions = [
        {"dimension": "apiLevel", "stringValue": "35"},
        {"dimension": "versionCode", "int64Value": "100"},
        {"dimension": "deviceModel", "stringValue": "google/coral"},
        {"dimension": "deviceBrand", "stringValue": "google"},
        {"dimension": "deviceType", "stringValue": "PHONE"},
        {"dimension": "countryCode", "stringValue": "US"},
    ]
    metrics = {
        "crashRateMetricSet": [
            {"metric": "crashRate", "decimalValue": {"value": "0.0042"}},
            {"metric": "crashRate7dUserWeighted", "decimalValue": {"value": "0.0039"}},
            {"metric": "userPerceivedCrashRate", "decimalValue": {"value": "0.0031"}},
            {"metric": "distinctUsers", "decimalValue": {"value": "57000"}},
        ],
        "anrRateMetricSet": [
            {"metric": "anrRate", "decimalValue": {"value": "0.0021"}},
            {"metric": "userPerceivedAnrRate", "decimalValue": {"value": "0.0018"}},
            {"metric": "distinctUsers", "decimalValue": {"value": "57000"}},
        ],
    }

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
        del headers, body
        metric_set = url.rsplit("/", 1)[-1].split(":", 1)[0]
        row = {
            "startTime": {
                "year": 2026,
                "month": 1,
                "day": 1,
                "hours": 0,
                "minutes": 0,
                "seconds": 0,
                "timeZone": "UTC",
            },
            "dimensions": dimensions,
            "metrics": metrics[metric_set],
        }
        return 200, json.dumps({"rows": [row]})

    return GooglePlayConsoleConnector(transport=transport)


def _valkey_contract_case(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ValkeyConnector over a fake client (one spec-exact row)."""
    import valkey

    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("id", pa.string()),
                pa.field("event_ts", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )

    def from_url(url: str, **kwargs: object) -> object:
        del url, kwargs

        class _Client:
            def scan_iter(self, match: str | None = None, count: int | None = None) -> Any:
                del match, count
                yield "event:0001"

            def type(self, key: str) -> str:
                del key
                return "hash"

            def hmget(self, key: str, fields: list[str]) -> list[str]:
                del key, fields
                return ["1", "2026-01-01T00:30:00+00:00"]

            def get(self, key: str) -> str:
                del key
                raise AssertionError("hash keys are read with hmget, never get")

            def close(self) -> None:
                pass

        return _Client()

    monkeypatch.setattr(valkey.Valkey, "from_url", from_url)
    return ValkeyConnector(
        streams=(
            ValkeyStream(
                spec=spec,
                pattern="event:*",
                time_field="event_ts",
                time_encoding="iso8601",
            ),
        ),
    )


# Connectors that cannot be built with no arguments get a factory here; a
# discovered connector with neither fails with an author-facing message.
_FACTORIES: dict[str, Callable[[pytest.MonkeyPatch], Connector]] = {
    "AshbyConnector": _ashby_contract_case,
    "HiBobConnector": _hibob_contract_case,
    "BuildkiteConnector": _buildkite_contract_case,
    "PostgresConnector": _postgres_contract_case,
    "RedshiftConnector": _redshift_contract_case,
    "BigQueryConnector": _bigquery_contract_case,
    "MySQLConnector": _mysql_contract_case,
    "Neo4jConnector": _neo4j_contract_case,
    "SqlServerConnector": _sqlserver_contract_case,
    "IcebergConnector": _iceberg_contract_case,
    "ZuoraConnector": _zuora_contract_case,
    "JiraConnector": _jira_contract_case,
    "FireworksConnector": _fireworks_contract_case,
    "SlackConnector": _slack_contract_case,
    "GooglePlayConsoleConnector": _google_play_console_contract_case,
    "SalesforceConnector": _salesforce_contract_case,
    "TypeformConnector": _typeform_contract_case,
    "HubSpotConnector": _hubspot_contract_case,
    "FacebookAdsConnector": _facebook_ads_contract_case,
    "GongConnector": _gong_contract_case,
    "GitHubConnector": _github_contract_case,
    "GoogleAdsConnector": _google_ads_contract_case,
    "GoogleSearchConsoleConnector": _google_search_console_contract_case,
    "SafetyCultureConnector": _safetyculture_contract_case,
    "IntercomConnector": _intercom_contract_case,
    "XAdsConnector": _x_ads_contract_case,
    "ValkeyConnector": _valkey_contract_case,
}


def _instantiate(cls: type, monkeypatch: pytest.MonkeyPatch) -> Connector:
    factory = _FACTORIES.get(cls.__name__)
    if factory is not None:
        return factory(monkeypatch)
    try:
        return cast(Connector, cls())
    except TypeError as exc:
        pytest.fail(
            f"{cls.__module__}.{cls.__name__} must be constructible with no arguments "
            f"or add a factory to test_connector_contract_gate (pass credentials via "
            f"the environment): {exc}"
        )


@pytest.mark.parametrize("connector_cls", _PARAMS)
def test_connector_passes_contract_gate(
    connector_cls: type | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if connector_cls is None:
        pytest.skip("no connector classes under src/balt yet")  # carries the skip mark
    connector = _instantiate(connector_cls, monkeypatch)
    name = getattr(connector, "name", None)
    assert isinstance(name, str) and name, (
        f"{connector_cls.__name__} must declare a non-empty str name"
    )
    assert_connector_contract(connector, CANONICAL_WINDOW)
