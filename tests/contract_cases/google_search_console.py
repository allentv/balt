"""Contract case for GoogleSearchConsoleConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "GoogleSearchConsoleConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GoogleSearchConsoleConnector: env credentials and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.google_search_console import GoogleSearchConsoleConnector

    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_SITE_URL", "sc-domain:example.test")
    monkeypatch.setenv("BALT_GOOGLE_SEARCH_CONSOLE_ACCESS_TOKEN", "gate-token")

    payload = json.dumps(
        {
            "rows": [
                {
                    "keys": [
                        "2026-01-01",
                        "gate query",
                        "https://example.test/",
                        "USA",
                        "DESKTOP",
                    ],
                    "clicks": 3.0,
                    "impressions": 40.0,
                    "ctr": 0.075,
                    "position": 5.5,
                }
            ]
        }
    ).encode()

    def transport(url: str, headers: Mapping[str, str], body: bytes) -> bytes:
        return payload

    return GoogleSearchConsoleConnector(transport=transport)
