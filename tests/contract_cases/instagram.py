"""Contract case for InstagramConnector."""

import json
from collections.abc import Mapping
from typing import Any

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "InstagramConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured InstagramConnector: env credentials and a fake transport.

    The fake answers each Graph edge with one spec-exact in-window row for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: one long-format
    insight value closing at 00:30 and one post timestamped 00:30 (the same
    house shape as tests/contract_cases/gong.py).
    """
    from balt.connectors.instagram import InstagramConnector, TransportResponse

    monkeypatch.setenv("BALT_INSTAGRAM_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_INSTAGRAM_ACCOUNT_ID", "gate-account-id")

    insights_payload: dict[str, Any] = {
        "data": [
            {
                "name": "reach",
                "period": "day",
                "values": [{"value": 42, "end_time": "2026-01-01T00:30:00+0000"}],
            }
        ]
    }
    media_payload: dict[str, Any] = {
        "data": [
            {
                "id": "17841400000000001",
                "caption": "Gate caption",
                "media_type": "IMAGE",
                "permalink": "https://www.instagram.com/p/ABCDEF/",
                "timestamp": "2026-01-01T00:30:00Z",
            }
        ]
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        payload = insights_payload if "/insights" in url else media_payload
        return TransportResponse(status=200, body=json.dumps(payload))

    return InstagramConnector(transport=transport)
