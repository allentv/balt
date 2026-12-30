"""Contract case for PardotConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "PardotConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured PardotConnector: env credentials and a fake transport (one record)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.pardot import PardotConnector, TransportResponse

    monkeypatch.setenv("BALT_PARDOT_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_PARDOT_BUSINESS_UNIT_ID", "gate-business-unit")

    payload = json.dumps(
        {
            "values": [
                {
                    "id": 420175,
                    "createdAt": "2026-01-01T00:30:00+00:00",
                    "updatedAt": "2026-01-01T00:30:00+00:00",
                }
            ]
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=payload)

    return PardotConnector(objects={"prospects": "prospects"}, transport=transport)
