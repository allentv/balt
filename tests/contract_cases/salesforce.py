"""Contract case for SalesforceConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "SalesforceConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured SalesforceConnector: env credentials and a fake transport (one record)."""
    import json
    from collections.abc import Mapping

    from balt.connectors.salesforce import SalesforceConnector

    monkeypatch.setenv("BALT_SALESFORCE_INSTANCE_URL", "https://gate.salesforce.test")
    monkeypatch.setenv("BALT_SALESFORCE_ACCESS_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "done": True,
            "records": [
                {
                    "attributes": {
                        "type": "Account",
                        "url": "/services/data/v68.0/sobjects/Account/001000000000001",
                    },
                    "Id": "001000000000001",
                    "CreatedDate": "2026-01-01T00:30:00.000Z",
                    "LastModifiedDate": "2026-01-01T00:30:00.000Z",
                }
            ],
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        return 200, payload

    return SalesforceConnector(objects={"accounts": "Account"}, transport=transport)
