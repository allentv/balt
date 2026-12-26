"""X Ads source connector: public imports for the ``x_ads`` package.

The implementation lives in ``connector.py`` and the fixed stream schemas in
``schemas.py``; this package initializer only re-exports the public names so
core stays importable with pyarrow alone.
"""

from balt.connectors.x_ads.connector import (
    Transport,
    TransportResponse,
    XAdsConnector,
    XAdsSettings,
    XAdsStream,
)
from balt.connectors.x_ads.schemas import CAMPAIGNS_SPEC, PROMOTED_TWEETS_SPEC

__all__ = [
    "CAMPAIGNS_SPEC",
    "PROMOTED_TWEETS_SPEC",
    "Transport",
    "TransportResponse",
    "XAdsConnector",
    "XAdsSettings",
    "XAdsStream",
]
