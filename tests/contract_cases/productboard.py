"""Contract case for ProductboardConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ProductboardConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ProductboardConnector: env token and a fake transport (one row per stream).

    Routes by request path and ``type[]`` so the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z returns a populated page for each of
    ``features``, ``items``, and ``notes``.
    """
    import json
    import urllib.parse
    from collections.abc import Mapping

    from balt.connectors.productboard import ProductboardConnector, TransportResponse

    monkeypatch.setenv("BALT_PRODUCTBOARD_API_TOKEN", "gate-api-token")

    feature: dict[str, object] = {
        "id": "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
        "type": "feature",
        "createdAt": "2026-01-01T00:10:00.000000Z",
        "updatedAt": "2026-01-01T00:30:00.000000Z",
        "fields": {"name": "Gate feature"},
        "relationships": {},  # undeclared: dropped by projection
    }
    item: dict[str, object] = {
        "id": "1a2b3c4d-5e6f-7081-92a3-b4c5d6e7f809",
        "type": "product",
        "createdAt": "2026-01-01T00:12:00.000000Z",
        "updatedAt": "2026-01-01T00:35:00.000000Z",
        "fields": {"name": "Gate product"},
        "relationships": {},  # undeclared: dropped by projection
    }
    note: dict[str, object] = {
        "id": "2b3c4d5e-6f70-8192-a3b4-c5d6e7f8091a",
        "type": "textNote",
        "createdAt": "2026-01-01T00:40:00.000000Z",
        "updatedAt": "2026-01-01T00:41:00.000000Z",
        "fields": {"title": "Gate note"},
        "relationships": {},  # undeclared: dropped by projection
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        parsed = urllib.parse.urlparse(url)
        if parsed.path.endswith("/notes"):
            records = [note]
        elif "product" in urllib.parse.parse_qs(parsed.query).get("type[]", []):
            records = [item]
        else:
            records = [feature]
        body = json.dumps({"data": records, "links": {}})
        return TransportResponse(status=200, body=body)

    return ProductboardConnector(transport=transport)
