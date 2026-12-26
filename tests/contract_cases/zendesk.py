"""Contract case for ZendeskConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ZendeskConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ZendeskConnector: env configuration and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.zendesk import TransportResponse, ZendeskConnector

    monkeypatch.setenv("BALT_ZENDESK_BASE_URL", "https://gate.zendesk.com")
    monkeypatch.setenv("BALT_ZENDESK_EMAIL", "gate@example.com")
    monkeypatch.setenv("BALT_ZENDESK_API_TOKEN", "gate-api-token")

    ticket = {
        "id": 91001,
        "created_at": "2026-01-01T00:10:00Z",
        "updated_at": "2026-01-01T00:30:00Z",
        "status": "open",
        "priority": "normal",
        "subject": "Gate ticket",
        "assignee_id": 42001,
        "requester_id": 33001,
        "url": "https://gate.zendesk.com/api/v2/tickets/91001.json",
        "tags": ["gate"],
    }
    user = {
        "id": 97001,
        "created_at": "2026-01-01T00:05:00Z",
        "updated_at": "2026-01-01T00:35:00Z",
        "name": "Gate user",
        "email": "gate@example.com",
        "role": "end-user",
        "active": True,
        "time_zone": "UTC",
    }
    # Canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: both records fall
    # inside it and end_of_stream ends each stream's pagination on the first page.
    page = json.dumps(
        {
            "tickets": [ticket],
            "users": [user],
            "end_of_stream": True,
            "after_cursor": "gate-cursor",
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=page)

    return ZendeskConnector(transport=transport)
