"""Contract case for GitHubConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GitHubConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GitHubConnector: env credentials and a fake transport (one issue)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.github import GitHubConnector
    from balt.connectors.github.connector import TransportResponse

    monkeypatch.setenv("BALT_GITHUB_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_GITHUB_REPOSITORY", "gate-org/gate-repo")

    issue = {
        "id": 1,
        "number": 1,
        "title": "Gate issue",
        "state": "open",
        "state_reason": None,
        "body": "Sanitized gate issue body",
        "user": {"login": "gate-user", "id": 1},
        "labels": [{"id": 1, "name": "bug", "color": "d73a4a"}],
        "assignees": [{"login": "gate-user", "id": 1}],
        "comments": 0,
        "created_at": "2026-01-01T00:10:00Z",
        "updated_at": "2026-01-01T00:30:00Z",
        "closed_at": None,
        "html_url": "https://github.com/gate-org/gate-repo/issues/1",
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(body=json.dumps([issue]).encode())

    return GitHubConnector(transport=transport)
