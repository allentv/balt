"""Apple Ads source connector: public imports for the ``apple_ads`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.apple_ads.connector import (
    AppleAdsApiError,
    AppleAdsConnector,
    AppleAdsSettings,
    AppleAdsStream,
    Transport,
)
from balt.connectors.apple_ads.schemas import (
    AD_GROUPS_SPEC,
    CAMPAIGNS_SPEC,
)

__all__ = [
    "AD_GROUPS_SPEC",
    "CAMPAIGNS_SPEC",
    "AppleAdsApiError",
    "AppleAdsConnector",
    "AppleAdsSettings",
    "AppleAdsStream",
    "Transport",
]
