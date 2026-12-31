"""Facebook Marketing source connector: public imports for the ``facebook_marketing`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.facebook_marketing.connector import (
    FacebookMarketingApiError,
    FacebookMarketingConnector,
    FacebookMarketingSettings,
    FacebookMarketingStream,
    Transport,
)
from balt.connectors.facebook_marketing.schemas import (
    AD_SETS_SPEC,
    CREATIVES_SPEC,
    CUSTOM_AUDIENCES_SPEC,
)

__all__ = [
    "AD_SETS_SPEC",
    "CREATIVES_SPEC",
    "CUSTOM_AUDIENCES_SPEC",
    "FacebookMarketingApiError",
    "FacebookMarketingConnector",
    "FacebookMarketingSettings",
    "FacebookMarketingStream",
    "Transport",
]
