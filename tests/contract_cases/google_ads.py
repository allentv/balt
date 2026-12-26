"""Contract case for GoogleAdsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GoogleAdsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleAdsConnector: env credentials and a fake transport (one row)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_ads import GoogleAdsConnector

    monkeypatch.setenv("BALT_GOOGLE_ADS_ACCESS_TOKEN", "gate-access-token")
    monkeypatch.setenv("BALT_GOOGLE_ADS_CUSTOMER_ID", "[PHONE]")

    payload = json.dumps(
        [
            {
                "results": [
                    {
                        "campaign": {
                            "id": "1001",
                            "name": "Gate campaign",
                            "status": "ENABLED",
                        },
                        "segments": {"date": "2026-01-01"},
                        "metrics": {
                            "impressions": "10",
                            "clicks": "2",
                            "cost_micros": "1500000",
                        },
                    }
                ]
            }
        ]
    ).encode()

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        return payload

    return GoogleAdsConnector(transport=transport)
