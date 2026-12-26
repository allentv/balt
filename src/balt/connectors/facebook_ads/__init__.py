"""Facebook Ads source connector: public imports for the ``facebook_ads`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.facebook_ads.connector import (
    FacebookAdsApiError,
    FacebookAdsConnector,
    FacebookAdsSettings,
    FacebookAdsStream,
)
from balt.connectors.facebook_ads.schemas import ADS_SPEC, CAMPAIGNS_SPEC

__all__ = [
    "ADS_SPEC",
    "CAMPAIGNS_SPEC",
    "FacebookAdsApiError",
    "FacebookAdsConnector",
    "FacebookAdsSettings",
    "FacebookAdsStream",
]
