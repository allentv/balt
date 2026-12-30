"""Contract case for IterableConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "IterableConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured IterableConnector: env credentials and a fake transport.

    The fake serves the canonical window 2026-01-01T00:00Z →
    2026-01-01T01:00Z: one campaign (`createdAt` 00:30) for `campaigns` and
    one item (`lastModified` 00:30) for the bound `product_items` stream,
    dispatched purely on the requested URL.
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.iterable import IterableConnector, TransportResponse

    monkeypatch.setenv("BALT_ITERABLE_API_KEY", "gate-api-key")
    monkeypatch.setenv("BALT_ITERABLE_BASE_URL", "https://gate.iterable.com")

    campaign: dict[str, Any] = {
        "id": 4471701234,
        "name": "Gate campaign",
        "type": "Blast",
        "campaignState": "Finished",
        "messageMedium": "email",
        "templateId": 778234,
        "createdAt": 1767227400000,  # 2026-01-01T00:30:00Z
        "updatedAt": 1767227460000,
        "startAt": 1767227400000,
        "endedAt": None,
        "sendSize": 12_500,
        "labels": ["winter"],
    }
    campaigns_payload: dict[str, Any] = {
        "campaigns": [campaign],
        "totalCampaignsCount": 1,
    }
    item: dict[str, Any] = {
        "catalogName": "products",
        "itemId": "sku-gate-1",
        "lastModified": 1767227400000,
        "value": {"price": 19.99},
    }
    items_payload: dict[str, Any] = {
        "catalogItemsWithProperties": [item],
        "totalItemsCount": 1,
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        if "/api/campaigns" in url:
            return TransportResponse(status=200, body=json.dumps(campaigns_payload))
        return TransportResponse(status=200, body=json.dumps(items_payload))

    return IterableConnector(catalogs={"product_items": "products"}, transport=transport)
