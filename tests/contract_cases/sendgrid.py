"""Contract case for SendGridConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SendGridConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SendGridConnector: env credentials and a fake transport.

    The fake answers each endpoint with populated fixtures valid for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: one message at
    00:30, the 2026-01-01 stats day row, and one bounce created at 00:45.
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.sendgrid import SendGridConnector, TransportResponse

    monkeypatch.setenv("BALT_SENDGRID_API_KEY", "gate-api-key")

    message = {
        "msg_id": "sg-msg-0001",
        "from_email": "sender@example.com",
        "to_email": "recipient@example.com",
        "subject": "Gate message",
        "status": "processed",
        "opens_count": 0,
        "clicks_count": 0,
        "last_event_time": "2026-01-01T00:30:00.000Z",
    }
    day = {
        "date": "2026-01-01",
        "stats": [
            {
                "metrics": {
                    "requests": 100,
                    "processed": 95,
                    "delivered": 90,
                    "opens": 10,
                    "unique_opens": 8,
                    "clicks": 5,
                    "unique_clicks": 4,
                    "bounces": 2,
                    "blocks": 1,
                    "deferred": 3,
                    "invalid_emails": 1,
                    "spam_reports": 0,
                    "unsubscribes": 1,
                }
            }
        ],
    }
    bounce = {
        "email": "bounced@example.com",
        "reason": "550 5.1.1 User unknown",
        "status": "5.1.1",
        "created": 1767228300,  # 2026-01-01T00:45:00Z
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "/v3/messages" in url:
            return TransportResponse(status=200, body=json.dumps({"messages": [message]}))
        if "/v3/stats" in url:
            return TransportResponse(status=200, body=json.dumps([day]))
        if "/v3/suppression/bounces" in url:
            return TransportResponse(status=200, body=json.dumps([bounce]))
        raise AssertionError(f"unexpected transport call: {url}")

    return SendGridConnector(transport=transport)
