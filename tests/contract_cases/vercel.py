"""Contract case for VercelConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "VercelConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured VercelConnector: env token/team and a fake transport (one row per stream)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.vercel import TransportResponse, VercelConnector

    monkeypatch.setenv("BALT_VERCEL_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_VERCEL_TEAM_ID", "gate-team")

    created_ms = 1767227400000  # 2026-01-01T00:30:00Z — inside the canonical window
    deployment = {
        "uid": "dpl-gate",
        "id": "dpl_gate_0001",
        "projectId": "prj_gate",
        "name": "gate-app",
        "url": "https://gate-app.vercel.app",
        "readyState": "READY",
        "state": "NORMAL",
        "target": "production",
        "created": created_ms,
        "ready": created_ms + 60_000,
        "creator": {"uid": "user-1", "email": "gate@example.com"},
    }
    project = {
        "accountId": "acct_gate",
        "id": "prj_gate",
        "name": "gate-app",
        "framework": "nextjs",
        "createdAt": created_ms,
        "updatedAt": created_ms + 60_000,
        "link": {"type": "git", "repo": "gate/repo"},
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "/v7/deployments" in url:
            payload = {"deployments": [deployment], "pagination": {"count": 1}}
        else:
            payload = {"projects": [project], "pagination": {"count": 1}}
        return TransportResponse(body=json.dumps(payload).encode())

    return VercelConnector(transport=transport)
