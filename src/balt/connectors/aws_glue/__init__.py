"""AWS Glue source connector: public imports for the ``aws_glue`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, so ``boto3`` still loads lazily on first extract and core stays
pyarrow-only.
"""

from balt.connectors.aws_glue.connector import AWSGlueConnector, AWSGlueSettings
from balt.connectors.aws_glue.schemas import (
    COLUMNS_SPEC,
    DATABASES_SPEC,
    PARTITIONS_SPEC,
    TABLES_SPEC,
)

__all__ = [
    "AWSGlueConnector",
    "AWSGlueSettings",
    "COLUMNS_SPEC",
    "DATABASES_SPEC",
    "PARTITIONS_SPEC",
    "TABLES_SPEC",
]
