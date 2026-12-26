"""Contract case for AshbyConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "AshbyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AshbyConnector: env credentials and a fake transport (one row each)."""
    import json
    from typing import Any

    from balt.connectors.ashby import AshbyConnector

    monkeypatch.setenv("BALT_ASHBY_API_KEY", "gate-api-key")

    application: dict[str, Any] = {
        "id": "00000000-0000-4000-8000-0000000000a1",
        "createdAt": "2026-01-01T00:10:00.000Z",
        "updatedAt": "2026-01-01T00:30:00.000Z",
        "status": "Active",
        "candidate": {
            "id": "00000000-0000-4000-8000-0000000000c1",
            "name": "Gate Candidate",
            "primaryEmailAddress": {"value": "gate@example.com", "type": "Personal"},
        },
        "currentInterviewStage": {
            "id": "00000000-0000-4000-8000-0000000000s1",
            "title": "Application Review",
        },
        "job": {"id": "00000000-0000-4000-8000-0000000000j1", "title": "Gate Role"},
        "archivedAt": None,
        "archiveReason": None,
        "source": None,
        "customFields": [],
    }
    schedule: dict[str, Any] = {
        "id": "00000000-0000-4000-8000-0000000000e1",
        "status": "Scheduled",
        "applicationId": "00000000-0000-4000-8000-0000000000a1",
        "interviewStageId": "00000000-0000-4000-8000-0000000000s1",
        "createdAt": "2026-01-01T00:20:00.000Z",
        "updatedAt": "2026-01-01T00:40:00.000Z",
        "interviewEvents": [
            {
                "id": "00000000-0000-4000-8000-0000000000e9",
                "startTime": "2026-01-01T00:45:00.000Z",
                "endTime": "2026-01-01T00:55:00.000Z",
            }
        ],
    }
    payloads = {
        "application.list": json.dumps(
            {"success": True, "results": [application], "moreDataAvailable": False}
        ),
        "interviewSchedule.list": json.dumps(
            {"success": True, "results": [schedule], "moreDataAvailable": False}
        ),
    }

    def transport(url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        return 200, payloads[url.rsplit("/", 1)[-1]]

    return AshbyConnector(transport=transport)
