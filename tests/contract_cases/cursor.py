"""Contract case for CursorConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "CursorConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured CursorConnector: env key and a fake transport (one row per stream)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.cursor import CursorConnector

    monkeypatch.setenv("BALT_CURSOR_API_KEY", "gate-api-key")

    def usage_row() -> dict[str, object]:
        return {
            "userId": 7,
            "email": "gate@example.com",
            "isActive": True,
            "date": 1_767_227_400_000,  # 2026-01-01T00:30:00Z, inside the canonical hour
            "day": "2026-01-01",
            "totalLinesAdded": 12,
            "totalAccepts": 3,
            "composerRequests": 1,
            "chatRequests": 2,
            "agentRequests": 0,
            "cmdkUsages": 0,
            "subscriptionIncludedReqs": 0,
            "apiKeyReqs": 0,
            "usageBasedReqs": 0,
            "bugbotUsages": 0,
            "mostUsedModel": "gpt-5",
            "applyMostUsedExtension": None,
            "tabMostUsedExtension": None,
            "clientVersion": "1.7.0",
            "undeclared": "dropped",  # not in DAILY_USAGE_SCHEMA: projection drops it
        }

    def audit_event() -> dict[str, object]:
        return {
            "event_id": "evt_gate_0001",
            "timestamp": "2026-01-01T00:30:00.000Z",
            "user_email": "gate@example.com",
            "event_type": "member.invite",
            "application_type": "web",
            "ip_address": "203.0.113.7",
            "event_data": {"role": "member"},
            "request_id": "undeclared",  # not in AUDIT_LOGS_SCHEMA: projection drops it
        }

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        if "/audit-logs" in url:
            payload: dict[str, object] = {
                "events": [audit_event()],
                "pagination": {
                    "page": 1,
                    "pageSize": 500,
                    "totalCount": 1,
                    "totalPages": 1,
                    "hasNextPage": False,
                    "hasPreviousPage": False,
                },
            }
        else:
            payload = {
                "data": [usage_row()],
                "pagination": {
                    "page": 1,
                    "pageSize": 1000,
                    "totalUsers": 1,
                    "totalPages": 1,
                    "hasNextPage": False,
                    "hasPreviousPage": False,
                },
            }
        return json.dumps(payload).encode()

    return CursorConnector(transport=transport)
