"""Contract case for GongConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GongConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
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
