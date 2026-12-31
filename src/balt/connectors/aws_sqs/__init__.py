"""Amazon SQS source connector: public imports for the ``aws_sqs`` package.

The implementation lives in ``connector.py``; there is no ``schemas.py``
because every stream is a caller-declared binding (design Decision 1): SQS
payloads are arbitrary, so schemas arrive with the caller's ``StreamSpec``.
This initializer only re-exports the public names, so the ``boto3`` driver
still loads lazily on first extract and core stays pyarrow-only.
"""

from balt.connectors.aws_sqs.connector import AWSSqsConnector, AWSSqsStream

__all__ = ["AWSSqsConnector", "AWSSqsStream"]
