"""Contract case for MixpanelConnector."""

import json
from collections.abc import Mapping
from typing import Any

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "MixpanelConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured MixpanelConnector: env credentials and a fake JSONL transport.

    The fake serves a sanitized JSONL fixture for the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z (one inclusive UTC day fetch; a
    single event at 00:30 that survives the half-open trim).
    """
    from balt.connectors.mixpanel import MixpanelConnector, TransportResponse

    monkeypatch.setenv("BALT_MIXPANEL_USERNAME", "gate-svc-user")
    monkeypatch.setenv("BALT_MIXPANEL_SECRET", "gate-svc-secret")
    monkeypatch.setenv("BALT_MIXPANEL_PROJECT_ID", "gate-project-id")

    event: dict[str, Any] = {
        "event": "gate_event",
        "properties": {
            "time": 1767227400000,  # 2026-01-01T00:30:00Z in milliseconds
            "distinct_id": "gate-user-1",
            "$insert_id": "gate-insert-1",
            "$session_id": "gate-session-1",
            "mp_processing_time_ms": 1767227400025,
            "plan": "pro",
        },
    }

    body = json.dumps(event) + "\n"

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=body)

    return MixpanelConnector(transport=transport)
