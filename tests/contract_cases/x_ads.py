"""Contract case for XAdsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "XAdsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured XAdsConnector: env credentials and a fake transport (one bucket)."""
    import json
    from collections.abc import Mapping
    from urllib.parse import parse_qs, urlparse

    from balt.connectors.x_ads import TransportResponse, XAdsConnector

    monkeypatch.setenv("BALT_X_ADS_ACCESS_TOKEN", "gate-token")
    monkeypatch.setenv("BALT_X_ADS_ACCOUNT_ID", "gate-account")

    discovery_ids = {"CAMPAIGN": ["gate-campaign"], "PROMOTED_TWEET": ["gate-promoted-tweet"]}
    metrics = {
        "impressions": [100],
        "clicks": [5],
        "engagements": [12],
        "billed_charge_local_micro": [250000],
    }

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if parsed.path.endswith("/active_entities"):
            ids = discovery_ids.get(query["entity"][0], [])
            body: object = {"data": [{"entity_id": entity_id} for entity_id in ids]}
        else:
            entity_ids = query["entity_ids"][0].split(",")
            body = {
                "data": [
                    {"id": entity_id, "id_data": [{"segment": None, "metrics": metrics}]}
                    for entity_id in entity_ids
                ]
            }
        return TransportResponse(status=200, body=json.dumps(body).encode())

    return XAdsConnector(transport=transport)
