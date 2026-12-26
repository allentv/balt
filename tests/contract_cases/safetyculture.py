"""Contract case for SafetyCultureConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SafetyCultureConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SafetyCultureConnector: env token and a fake transport (one inspection)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.safetyculture import SafetyCultureConnector
    from balt.connectors.safetyculture.connector import TransportResponse

    monkeypatch.setenv("BALT_SAFETYCULTURE_API_TOKEN", "gate-token")

    body = json.dumps(
        {
            "metadata": {"next_page": None, "remaining_records": 0},
            "data": [
                {
                    "id": "audit-gate",
                    "name": "Gate inspection",
                    "archived": False,
                    "owner_id": "user-owner",
                    "owner_name": "Pat Owner",
                    "author_id": "user-author",
                    "author_name": "Sam Author",
                    "template_id": "template-gate",
                    "template_name": "Gate template",
                    "score": 9.0,
                    "max_score": 10.0,
                    "score_percentage": 90.0,
                    "duration": 600,
                    "created_at": "2026-01-01T00:10:00.000Z",
                    "modified_at": "2026-01-01T00:30:00.000Z",
                    "date_completed": "2026-01-01T00:40:00.000Z",
                    "conducted_on": "2026-01-01T00:15:00.000Z",
                    "location": "Gate site",
                }
            ],
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        return TransportResponse(status=200, body=body)

    return SafetyCultureConnector(transport=transport)
