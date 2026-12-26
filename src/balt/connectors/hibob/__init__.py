"""HiBob source connector: public imports for the ``hibob`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.hibob.connector import HiBobConnector, HiBobSettings
from balt.connectors.hibob.schemas import TIME_OFF_CHANGES_SPEC

__all__ = ["HiBobConnector", "HiBobSettings", "TIME_OFF_CHANGES_SPEC"]
