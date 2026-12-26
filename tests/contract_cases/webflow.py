"""Contract case for WebflowConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "WebflowConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured WebflowConnector: env configuration and a fake transport.

    Populated fakes for all three streams return one row apiece inside the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z (the house shape
    lives in tests/contract_cases/gong.py).
    """
    import json
    from collections.abc import Mapping
    from urllib.parse import urlsplit

    from balt.connectors.webflow import WebflowConnector

    monkeypatch.setenv("BALT_WEBFLOW_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_WEBFLOW_SITE_ID", "gate-site")

    site = {
        "id": "gate-site-1",
        "workspaceId": "gate-workspace",
        "displayName": "Gate Site",
        "shortName": "gate",
        "previewUrl": "https://gate.webflow.io",
        "timeZone": "Etc/UTC",
        "createdOn": "2025-06-01T12:00:00Z",
        "lastUpdated": "2026-01-01T00:30:00Z",
        "lastPublished": "2026-01-01T00:45:00Z",
    }
    collection = {
        "id": "gate-collection",
        "displayName": "Gate Collection",
        "singularName": "Gate Entry",
        "slug": "gate-collection",
        "createdOn": "2025-07-01T00:00:00Z",
        "lastUpdated": "2026-01-01T00:35:00Z",
        "fields": [{"id": "f-name", "type": "PlainText", "slug": "name"}],
    }
    item = {
        "id": "gate-item",
        "cmsLocaleId": "gate-locale",
        "lastPublished": "2026-01-01T00:50:00Z",
        "lastUpdated": "2026-01-01T00:30:00Z",
        "createdOn": "2025-08-01T00:00:00Z",
        "isArchived": False,
        "isDraft": False,
        "fieldData": {"name": "Gate Item", "slug": "gate-item"},
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        path = urlsplit(url).path
        if path == "/v2/sites":
            body = {"sites": [site]}
        elif path == "/v2/sites/gate-site/collections":
            body = {"collections": [collection]}
        elif path == "/v2/collections/gate-collection/items":
            body = {
                "items": [item],
                "pagination": {"limit": 100, "offset": 0, "total": 1},
            }
        else:
            raise AssertionError(f"unexpected transport call: {url}")
        return 200, json.dumps(body).encode()

    return WebflowConnector(transport=transport)
