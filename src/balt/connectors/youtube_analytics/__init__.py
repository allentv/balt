"""YouTube Analytics source connector: public imports for the ``youtube_analytics`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.youtube_analytics.connector import (
    Transport,
    YouTubeAnalyticsApiError,
    YouTubeAnalyticsConnector,
    YouTubeAnalyticsSettings,
    YouTubeAnalyticsStream,
)
from balt.connectors.youtube_analytics.schemas import (
    DAILY_SCHEMA,
    DAILY_SPEC,
    VIDEO_DAILY_SCHEMA,
    VIDEO_DAILY_SPEC,
)

__all__ = [
    "DAILY_SCHEMA",
    "DAILY_SPEC",
    "VIDEO_DAILY_SCHEMA",
    "VIDEO_DAILY_SPEC",
    "Transport",
    "YouTubeAnalyticsApiError",
    "YouTubeAnalyticsConnector",
    "YouTubeAnalyticsSettings",
    "YouTubeAnalyticsStream",
]
