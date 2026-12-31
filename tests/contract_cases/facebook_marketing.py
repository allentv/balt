"""Contract case for FacebookMarketingConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "FacebookMarketingConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured FacebookMarketingConnector: env credentials and a fake transport.

    The fake routes each stream's request by edge and answers with one
    spec-exact row for the canonical window 2026-01-01T00:00Z ->
    2026-01-01T01:00Z: every row's creation timestamp falls inside the
    half-open window, so each stream emits exactly one row.
    """
    import json
    from collections.abc import Mapping
    from urllib.parse import urlsplit

    from balt.connectors.facebook_marketing import FacebookMarketingConnector

    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID", "gate-account")

    rows_by_edge: dict[str, list[dict[str, object]]] = {
        "customaudiences": [
            {
                "id": "6001",
                "name": "Gate Audience",
                "description": "Gate fixture audience",
                "subtype": "EMAIL",
                "audience_size": 42,
                "time_created": 1767227400,  # 2026-01-01T00:30:00Z (epoch seconds)
            }
        ],
        "adsets": [
            {
                "id": "7001",
                "name": "Gate Ad Set",
                "campaign_id": "5001",
                "configured_status": "ACTIVE",
                "created_time": "2026-01-01T00:30:00+00:00",
            }
        ],
        "ads": [
            {
                "id": "3001",
                "created_time": "2026-01-01T00:15:00+00:00",
                "creative": {
                    "id": "9001",
                    "name": "Gate Creative",
                    "status": "ACTIVE",
                    "title": "Gate title",
                    "body": "Gate body",
                    "object_type": "share",
                },
            }
        ],
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        edge = urlsplit(url).path.rsplit("/", 1)[-1]
        payload: dict[str, object] = {"data": rows_by_edge.get(edge, [])}
        return 200, json.dumps(payload).encode()

    return FacebookMarketingConnector(transport=transport)
