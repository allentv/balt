"""Contract case for SlackConnector."""

from datetime import UTC, datetime

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SlackConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SlackConnector: env credentials and a fake transport (one message)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.slack import SlackConnector

    monkeypatch.setenv("BALT_SLACK_BOT_TOKEN", "gate-bot-token")

    ts = f"{datetime(2026, 1, 1, 0, 2, 30, tzinfo=UTC).timestamp():.6f}"
    body = json.dumps(
        {
            "ok": True,
            "messages": [
                {"type": "message", "ts": ts, "user": "U0EXAMPLE", "text": "gate message"}
            ],
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str]) -> bytes:
        return body

    return SlackConnector(channels={"events": "C0EXAMPLE"}, transport=transport)
