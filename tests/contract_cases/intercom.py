"""Contract case for IntercomConnector."""

from datetime import UTC, datetime

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "IntercomConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured IntercomConnector: env credentials and a fake transport (one conversation)."""
    import json

    from balt.connectors.intercom import IntercomConnector

    monkeypatch.setenv("BALT_INTERCOM_ACCESS_TOKEN", "gate-token")

    now = int(datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp())
    conversation = {
        "type": "conversation",
        "id": "gate-1",
        "created_at": now - 60,
        "updated_at": now,
        "waiting_since": None,
        "snoozed_until": None,
        "open": False,
        "state": "closed",
        "read": True,
        "priority": "none",
        "title": "Gate conversation",
        "admin_assignee_id": 0,
        "team_assignee_id": 0,
        "source": {"type": "email"},
        "contacts": {
            "type": "contact.list",
            "contacts": [{"type": "contact", "id": "gate-contact"}],
        },
    }
    payload = json.dumps(
        {
            "type": "conversation.list",
            "pages": {"type": "pages", "page": 1, "per_page": 150},
            "total_count": 1,
            "conversations": [conversation],
        }
    )

    def transport(url: str, headers: dict[str, str], body: str) -> tuple[int, str]:
        return 200, payload

    return IntercomConnector(transport=transport)
