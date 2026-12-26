"""Contract case for ZohoConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ZohoConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ZohoConnector: env configuration and a fake transport (one record)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.zoho import ZohoConnector

    monkeypatch.setenv("BALT_ZOHO_API_DOMAIN", "https://gate.zohoapis.test")
    monkeypatch.setenv("BALT_ZOHO_ACCESS_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "data": [
                {
                    "Id": 410000000000001,
                    "Created_Time": "2026-01-01T00:30:00+00:00",
                    "Modified_Time": "2026-01-01T00:30:00+00:00",
                }
            ],
            "info": {"page": 1, "per_page": 200, "count": 1, "more_records": False},
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        return 200, payload  # one short page ends the search

    return ZohoConnector(modules={"leads": "Leads"}, transport=transport)
