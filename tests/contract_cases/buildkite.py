"""Contract case for BuildkiteConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "BuildkiteConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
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
