"""Contract case for HubSpotConnector."""

from datetime import UTC, datetime

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "HubSpotConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured HubSpotConnector: env token and a fake transport (one contact)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.hubspot import HubSpotConnector

    monkeypatch.setenv("BALT_HUBSPOT_PRIVATE_APP_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "total": 1,
            "results": [
                {
                    "id": "contact-gate",
                    "properties": {
                        "email": "gate@example.test",
                        "firstname": "Gate",
                        "lastname": "Contact",
                        "lifecyclestage": "lead",
                        "createdate": str(
                            round(
                                datetime(2026, 1, 1, 0, 10, tzinfo=UTC).timestamp()
                                * 1000
                            )
                        ),
                        "lastmodifieddate": str(
                            round(
                                datetime(2026, 1, 1, 0, 30, tzinfo=UTC).timestamp()
                                * 1000
                            )
                        ),
                    },
                }
            ],
        }
    ).encode()

    def transport(
        method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> bytes:
        return payload

    return HubSpotConnector(transport=transport)
