"""Xero source connector: public imports for the ``xero`` package.

The implementation lives in ``connector.py`` and the fixed declarations in
``schemas.py``; this package initializer only re-exports the public names, so
core stays pyarrow-only and HTTP stays on the standard library.
"""

from balt.connectors.xero.connector import (
    Transport,
    XeroConnector,
    XeroSettings,
    XeroStream,
)
from balt.connectors.xero.schemas import (
    CONTACTS_SCHEMA,
    CONTACTS_SPEC,
    INVOICES_SCHEMA,
    INVOICES_SPEC,
    PAYMENTS_SCHEMA,
    PAYMENTS_SPEC,
)

__all__ = [
    "CONTACTS_SCHEMA",
    "CONTACTS_SPEC",
    "INVOICES_SCHEMA",
    "INVOICES_SPEC",
    "PAYMENTS_SCHEMA",
    "PAYMENTS_SPEC",
    "Transport",
    "XeroConnector",
    "XeroSettings",
    "XeroStream",
]
