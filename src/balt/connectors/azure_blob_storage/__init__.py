"""Azure Blob source connector: public imports for the ``azure_blob_storage`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so the ``azure-storage-blob`` SDK still loads
lazily on first extract and core stays pyarrow-only. Streams are
caller-declared bindings (the arbitrary-source house pattern), so there is
no ``schemas.py``.
"""

from balt.connectors.azure_blob_storage.connector import (
    AzureBlobConnector,
    AzureBlobSettings,
    AzureBlobStream,
)

__all__ = ["AzureBlobConnector", "AzureBlobSettings", "AzureBlobStream"]
