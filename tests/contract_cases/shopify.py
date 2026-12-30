"""Contract case for ShopifyConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ShopifyConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ShopifyConnector: env configuration and a fake transport.

    The fake answers each connection with one in-window node for the
    canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    """
    import json
    from collections.abc import Mapping
    from typing import Any

    from balt.connectors.shopify import ShopifyConnector, TransportResponse

    monkeypatch.setenv("BALT_SHOPIFY_SHOP", "gate.myshopify.com")
    monkeypatch.setenv("BALT_SHOPIFY_ACCESS_TOKEN", "gate-access-token")

    nodes: dict[str, list[dict[str, Any]]] = {
        "orders": [
            {
                "id": "gid://shopify/Order/1001",
                "name": "#1001",
                "number": 1001,
                "email": "gate@example.com",
                "customer": {"id": "gid://shopify/Customer/3001"},
                "createdAt": "2026-01-01T00:10:00Z",
                "updatedAt": "2026-01-01T00:30:00Z",
                "processedAt": "2026-01-01T00:15:00Z",
                "cancelledAt": None,
                "closedAt": None,
                "currencyCode": "USD",
                "displayFinancialStatus": "paid",
                "displayFulfillmentStatus": "fulfilled",
                "test": False,
                "tags": ["gate"],
                "totalPriceSet": {"shopMoney": {"amount": "42.00", "currencyCode": "USD"}},
            }
        ],
        "products": [
            {
                "id": "gid://shopify/Product/2001",
                "title": "Gate product",
                "handle": "gate-product",
                "status": "ACTIVE",
                "vendor": "Acme",
                "productType": "Shirt",
                "tags": ["gate"],
                "publishedAt": "2026-01-01T00:05:00Z",
                "createdAt": "2026-01-01T00:05:00Z",
                "updatedAt": "2026-01-01T00:30:00Z",
            }
        ],
        "customers": [
            {
                "id": "gid://shopify/Customer/3001",
                "firstName": "Gate",
                "lastName": "Customer",
                "phone": "+15550100",
                "defaultEmailAddress": {"emailAddress": "gate@example.com"},
                "numberOfOrders": 1,
                "amountSpent": {"amount": "42.00", "currencyCode": "USD"},
                "state": "ENABLED",
                "tags": ["gate"],
                "createdAt": "2026-01-01T00:05:00Z",
                "updatedAt": "2026-01-01T00:45:00Z",
            }
        ],
    }

    def transport(
        url: str, headers: Mapping[str, str], body: bytes | None
    ) -> TransportResponse:
        if body is None:
            raise AssertionError("the connector always POSTs a JSON document")
        document = json.loads(body)
        query = str(document["query"])
        connection = next(
            (name for name in ("orders", "products", "customers") if f"{name}(" in query),
            "orders",
        )
        payload = {
            "data": {
                connection: {
                    "nodes": nodes[connection],
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                }
            }
        }
        return TransportResponse(status=200, body=json.dumps(payload))

    return ShopifyConnector(transport=transport)
