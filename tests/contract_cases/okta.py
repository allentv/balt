"""Contract case for OktaConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "OktaConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured OktaConnector: env credentials and a fake transport.

    The fake serves one fully-populated user and one System Log event, both
    timestamped inside the canonical window 2026-01-01T00:00Z → 2026-01-01T01:00Z,
    for either stream's URL.
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.okta import OktaConnector, TransportResponse

    monkeypatch.setenv("BALT_OKTA_ORG_URL", "https://gate.okta.com")
    monkeypatch.setenv("BALT_OKTA_API_TOKEN", "gate-api-token")

    user = {
        "id": "00ugateuser",
        "status": "ACTIVE",
        "created": "2026-01-01T00:15:00.000Z",
        "activated": "2026-01-01T00:20:00.000Z",
        "statusChanged": "2026-01-01T00:20:00.000Z",
        "lastUpdated": "2026-01-01T00:25:00.000Z",
        "profile": {
            "login": "gate@example.com",
            "email": "gate@example.com",
            "firstName": "Gate",
            "lastName": "Example",
        },
        "credentials": {"provider": {"type": "OKTA"}},
    }
    event = {
        "uuid": "gate-event-0001",
        "published": "2026-01-01T00:30:00.777Z",
        "eventType": "user.session.start",
        "displayMessage": "Gate login",
        "severity": "INFO",
        "outcome": {"result": "SUCCESS"},
        "actor": {
            "id": "00ugateuser",
            "type": "User",
            "alternateId": "gate@example.com",
            "displayName": "Gate Example",
        },
        "client": {"ipAddress": "203.0.113.9"},
        "target": [{"id": "o1gate", "type": "AppInstance"}],
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        del headers
        payload = event if url.split("?")[0].endswith("/logs") else user
        return TransportResponse(body=json.dumps([payload]).encode())

    return OktaConnector(transport=transport)
