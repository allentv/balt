"""HubSpot source connector: public imports for the ``hubspot`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names.
"""

from balt.connectors.hubspot.connector import HubSpotConnector, HubSpotSettings
from balt.connectors.hubspot.schemas import CONTACTS_SCHEMA, CONTACTS_SPEC

__all__ = ["CONTACTS_SCHEMA", "CONTACTS_SPEC", "HubSpotConnector", "HubSpotSettings"]
