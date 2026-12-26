"""Google Ads source connector: public imports for the ``google_ads`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.google_ads.connector import (
    GoogleAdsConnector,
    GoogleAdsSettings,
    GoogleAdsStream,
)
from balt.connectors.google_ads.schemas import CAMPAIGNS_SPEC

__all__ = ["CAMPAIGNS_SPEC", "GoogleAdsConnector", "GoogleAdsSettings", "GoogleAdsStream"]
