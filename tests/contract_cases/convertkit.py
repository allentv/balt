"""Contract case for ConvertKitConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ConvertKitConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ConvertKitConnector: env credentials and a fake transport.

    Serves the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z with
    one subscriber and one campaign created at 00:30Z (both streams are
    windowed on ``created_at``).
    """
    import json
    from collections.abc import Mapping

    from balt.connectors.convertkit import ConvertKitConnector, TransportResponse

    monkeypatch.setenv("BALT_CONVERTKIT_API_KEY", "gate-kit-api-key")

    subscriber: dict[str, object] = {
        "id": 501,
        "email_address": "gate@example.com",
        "state": "active",
        "first_name": "Gate",
        "created_at": "2026-01-01T00:30:00Z",
        "updated_at": "2026-01-01T00:30:00Z",
        "fields": {"website": "https://example.com"},
        "tags": [{"id": 1, "name": "newsletter"}],
    }
    campaign: dict[str, object] = {
        "id": 901,
        "subject": "Gate campaign",
        "status": "sent",
        "created_at": "2026-01-01T00:30:00Z",
        "send_at": "2026-01-01T00:45:00Z",
        "published_at": "2026-01-01T00:45:00Z",
        "content": "<html>...</html>",
    }

    def _page(record_key: str, record: dict[str, object]) -> str:
        return json.dumps(
            {
                record_key: [record],
                "pagination": {
                    "has_previous_page": False,
                    "has_next_page": False,
                    "end_cursor": None,
                },
            }
        )

    pages = {
        "/v4/subscribers": _page("subscribers", subscriber),
        "/v4/broadcasts": _page("broadcasts", campaign),
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        from urllib.parse import urlparse

        path = urlparse(url).path
        body = pages.get(path)
        if body is None:
            raise AssertionError(f"unexpected transport call: {url}")
        return TransportResponse(status=200, body=body)

    return ConvertKitConnector(transport=transport)
