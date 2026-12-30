"""Contract case for PostHogConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "PostHogConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured PostHogConnector: env credentials and a fake transport.

    Serves sanitized fixtures for the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z: two events inside the window and
    one ``active_users`` day row (the window contains 2026-01-01's midnight).
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.posthog import PostHogConnector, TransportResponse

    monkeypatch.delenv("BALT_POSTHOG_HOST", raising=False)
    monkeypatch.setenv("BALT_POSTHOG_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_POSTHOG_PROJECT_ID", "gate-project")

    events = json.dumps(
        {
            "query_status": "completed",
            "columns": [
                "uuid",
                "timestamp",
                "event",
                "distinct_id",
                "session_id",
                "properties",
            ],
            "results": [
                [
                    "gate-00000001",
                    "2026-01-01T00:15:00.000000Z",
                    "gate_view",
                    "user-1",
                    "session-1",
                    {"referrer": "https://example.com"},
                ],
                [
                    "gate-00000002",
                    "2026-01-01T00:45:00.000000Z",
                    "gate_click",
                    "user-2",
                    None,
                    {"referrer": None},
                ],
            ],
        }
    )
    active_users = json.dumps(
        {
            "query_status": "completed",
            "columns": ["event_date", "active_users"],
            "results": [["2026-01-01", 2]],
        }
    )

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> TransportResponse:
        del url, headers
        request: dict[str, Any] = json.loads(body)
        query = str(request["query"]["query"])
        text = active_users if "GROUP BY event_date" in query else events
        return TransportResponse(status=200, body=text)

    return PostHogConnector(transport=transport)
