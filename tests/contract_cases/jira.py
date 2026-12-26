"""Contract case for JiraConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "JiraConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured JiraConnector: env credentials and a fake transport (one issue)."""
    import json

    from balt.connectors.jira import JiraConnector

    monkeypatch.setenv("BALT_JIRA_BASE_URL", "https://gate.atlassian.net")
    monkeypatch.setenv("BALT_JIRA_EMAIL", "gate@example.com")
    monkeypatch.setenv("BALT_JIRA_API_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "issues": [
                {
                    "id": "10001",
                    "key": "GATE-1",
                    "fields": {
                        "summary": "Gate issue",
                        "issuetype": {"name": "Task"},
                        "status": {"name": "In Progress"},
                        "priority": {"name": "Medium"},
                        "assignee": {"displayName": "Pat Example"},
                        "reporter": {"displayName": "Sam Example"},
                        "resolution": None,
                        "created": "2026-01-01T00:15:00.000+0000",
                        "updated": "2026-01-01T00:30:00.000+0000",
                    },
                }
            ],
            "isLast": True,
        }
    )

    def transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
        return 200, payload

    return JiraConnector(transport=transport)
