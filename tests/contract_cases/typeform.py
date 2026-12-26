"""Contract case for TypeformConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "TypeformConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured TypeformConnector: env credentials and a fake transport (one response)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.typeform import TypeformConnector

    monkeypatch.setenv("BALT_TYPEFORM_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "total_items": 1,
            "page_count": 1,
            "items": [
                {
                    "token": "gate-response-token",
                    "response_id": "gate-response",
                    "submitted_at": "2026-01-01T00:30:00Z",
                    "landed_at": "2026-01-01T00:29:30Z",
                    "answers": [
                        {
                            "field": {"id": "q1", "type": "short_text"},
                            "type": "text",
                            "text": "gate",
                        }
                    ],
                }
            ],
        }
    )

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
        return 200, payload

    return TypeformConnector(forms={"responses": "form-gate"}, transport=transport)
