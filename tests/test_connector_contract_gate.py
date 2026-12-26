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
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import pyarrow as pa
import pytest

import balt
from balt.connectors.postgres import PostgresConnector, PostgresStream
from balt.contracts import Connector, ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

CANONICAL_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=timezone.utc),
    end=datetime(2026, 1, 1, 1, tzinfo=timezone.utc),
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
        {"id": 1, "event_ts": datetime(2026, 1, 1, 0, 30, tzinfo=timezone.utc)}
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

    ts = f"{datetime(2026, 1, 1, 0, 2, 30, tzinfo=timezone.utc).timestamp():.6f}"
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


# Connectors that cannot be built with no arguments get a factory here; a
# discovered connector with neither fails with an author-facing message.
_FACTORIES: dict[str, Callable[[pytest.MonkeyPatch], Connector]] = {
    "BuildkiteConnector": _buildkite_contract_case,
    "PostgresConnector": _postgres_contract_case,
    "ZuoraConnector": _zuora_contract_case,
    "JiraConnector": _jira_contract_case,
    "FireworksConnector": _fireworks_contract_case,
    "SlackConnector": _slack_contract_case,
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
