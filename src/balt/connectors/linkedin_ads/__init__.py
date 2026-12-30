"""LinkedIn Ads source connector: public imports for the ``linkedin_ads`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.linkedin_ads.connector import (
    LinkedInAdsApiError,
    LinkedInAdsConnector,
    LinkedInAdsSettings,
    LinkedInAdsStream,
    Transport,
)
from balt.connectors.linkedin_ads.schemas import (
    ANALYTICS_SCHEMA,
    CAMPAIGNS_SPEC,
    CREATIVES_SPEC,
)

__all__ = [
    "ANALYTICS_SCHEMA",
    "CAMPAIGNS_SPEC",
    "CREATIVES_SPEC",
    "LinkedInAdsApiError",
    "LinkedInAdsConnector",
    "LinkedInAdsSettings",
    "LinkedInAdsStream",
    "Transport",
]
