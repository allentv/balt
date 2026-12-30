"""Contract case for MailgunConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "MailgunConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured MailgunConnector: env credentials and a fake transport.

    The fake answers each endpoint with populated fixtures valid for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z: one event and
    one stored message, both timestamped 00:30 (epoch 1767227400), with no
    ``paging.next`` so each extract stops after one page.
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.mailgun import MailgunConnector, TransportResponse

    monkeypatch.setenv("BALT_MAILGUN_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_MAILGUN_DOMAIN", "gate.example.com")

    event: dict[str, Any] = {
        "id": "ev-gate-0001",
        "event": "delivered",
        "timestamp": 1767227400.0,  # 2026-01-01T00:30:00Z
        "recipient": "recipient@example.com",
        "message": {
            "headers": {
                "from": "Sender <sender@example.com>",
                "subject": "Gate message",
            }
        },
        "severity": "info",
        "tags": ["gate"],
    }
    message: dict[str, Any] = {
        "id": "<gate-0001@gate.example.com>",
        "event": "accepted",
        "timestamp": 1767227400.0,  # 2026-01-01T00:30:00Z
        "recipient": "recipient@example.com",
        "message": {
            "headers": {
                "from": "Sender <sender@example.com>",
                "subject": "Gate message",
            }
        },
        "method": "HTTP API",
        "severity": "info",
        "storage": {"url": "https://storage.example.test/gate-0001"},
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if url.endswith("/events") or "/events?" in url:
            return TransportResponse(status=200, body=json.dumps({"items": [event]}))
        if url.endswith("/messages") or "/messages?" in url:
            return TransportResponse(status=200, body=json.dumps({"items": [message]}))
        raise AssertionError(f"unexpected transport call: {url}")

    return MailgunConnector(transport=transport)
