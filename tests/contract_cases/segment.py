"""Contract case for SegmentConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SegmentConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SegmentConnector: env token, a bound plan id, fake transport."""
    import json
    import urllib.parse
    from collections.abc import Mapping

    from balt.connectors.segment import SegmentConnector, TransportResponse

    monkeypatch.setenv("BALT_SEGMENT_ACCESS_TOKEN", "gate-access-token")

    plan = {
        "id": "tp_gate",
        "name": "Gate plan",
        "slug": "gate-plan",
        "description": "contract-gate tracking plan",
        "type": "LIVE",
        "createdAt": "2026-01-01T00:10:00.000Z",
        "updatedAt": "2026-01-01T00:30:00.000Z",
    }
    rule = {
        "type": "TRACK",
        "key": "Gate Event",
        "version": 1,
        "jsonSchema": {"type": "object", "properties": {"userId": {"type": "string"}}},
        "createdAt": "2026-01-01T00:20:00.000Z",
        "updatedAt": "2026-01-01T00:35:00.000Z",
        "deprecatedAt": None,
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        path = urllib.parse.urlparse(url).path
        if path.endswith("/rules"):
            payload = {"data": {"rules": [rule], "pagination": {"current": "MA=="}}}
        else:
            payload = {
                "data": {"trackingPlans": [plan], "pagination": {"current": "MA=="}}
            }
        return TransportResponse(status=200, body=json.dumps(payload))

    return SegmentConnector(plans={"gate_rules": "tp_gate"}, transport=transport)
