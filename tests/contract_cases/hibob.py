"""Contract case for HiBobConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "HiBobConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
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
