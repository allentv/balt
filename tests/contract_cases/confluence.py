"""Contract case for ConfluenceConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "ConfluenceConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ConfluenceConnector: env credentials and a fake transport.

    The transport routes on the request URL (CQL picks pages vs. blogposts,
    the v2 listing picks spaces) and serves one spec-exact row per stream for
    the canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z.
    """
    import json
    from urllib.parse import parse_qs, urlparse

    from balt.connectors.confluence import ConfluenceConnector

    monkeypatch.setenv("BALT_CONFLUENCE_BASE_URL", "https://gate.atlassian.net")
    monkeypatch.setenv("BALT_CONFLUENCE_EMAIL", "gate@example.com")
    monkeypatch.setenv("BALT_CONFLUENCE_API_TOKEN", "gate-token")

    def search_page(results: list[dict[str, object]]) -> str:
        return json.dumps({"results": results, "size": len(results), "_links": {}})

    pages = search_page(
        [
            {
                "content": {"id": "10001", "type": "page", "status": "current"},
                "title": "Gate page",
                "url": "/wiki/spaces/GATE/pages/10001",
                "lastModified": "2026-01-01T00:30:00.000+00:00",
                "space": {"key": "GATE", "name": "Gate Space"},
            }
        ]
    )
    blogposts = search_page(
        [
            {
                "content": {"id": "20001", "type": "blogpost", "status": "current"},
                "title": "Gate blogpost",
                "url": "/wiki/spaces/GATE/blogposts/20001",
                "lastModified": "2026-01-01T00:45:00.000+00:00",
                "space": {"key": "GATE", "name": "Gate Space"},
            }
        ]
    )
    spaces = json.dumps(
        {
            "results": [
                {
                    "id": "30001",
                    "key": "GATE",
                    "name": "Gate Space",
                    "type": "global",
                    "status": "current",
                    "createdAt": "2026-01-01T00:15:00.000Z",
                }
            ],
            "_links": {},
        }
    )

    def transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
        parsed = urlparse(url)
        if parsed.path.endswith("/wiki/api/v2/spaces"):
            return 200, spaces
        cql = parse_qs(parsed.query).get("cql", [""])[0]
        if "type = blogpost" in cql:
            return 200, blogposts
        return 200, pages

    return ConfluenceConnector(transport=transport)
