"""Contract case for YouTubeAnalyticsConnector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "YouTubeAnalyticsConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured YouTubeAnalyticsConnector: env token and a fake transport."""
    import json
    from collections.abc import Mapping

    from balt.connectors.youtube_analytics import YouTubeAnalyticsConnector

    monkeypatch.setenv("BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN", "gate-access-token")

    metrics = ["views", "likes", "estimatedMinutesWatched", "subscribersGained", "subscribersLost"]
    data_types = {
        "day": "STRING",
        "video": "STRING",
        "views": "INTEGER",
        "likes": "INTEGER",
        "estimatedMinutesWatched": "FLOAT",
        "subscribersGained": "INTEGER",
        "subscribersLost": "INTEGER",
    }

    def payload(names: list[str], row: list[object]) -> bytes:
        return json.dumps(
            {
                "kind": "youtubeAnalytics#resultTable",
                "columnHeaders": [
                    {
                        "name": name,
                        "dataType": data_types[name],
                        "columnType": "DIMENSION" if name in ("day", "video") else "METRIC",
                    }
                    for name in names
                ],
                "rows": [row],
            }
        ).encode()

    # One spec-exact report per stream for the canonical window
    # 2026-01-01T00:00Z -> 2026-01-01T01:00Z: the 2026-01-01 row's UTC
    # midnight lies inside the half-open window.
    reports = {
        "day": payload(["day", *metrics], ["2026-01-01", 120, 5, 42.5, 3, 1]),
        "day,video": payload(
            ["day", "video", *metrics], ["2026-01-01", "vid-0001", 120, 5, 42.5, 3, 1]
        ),
    }

    def transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        from urllib.parse import parse_qs, urlsplit

        dimensions = parse_qs(urlsplit(url).query)["dimensions"][0]
        return 200, reports[dimensions]

    return YouTubeAnalyticsConnector(transport=transport)
