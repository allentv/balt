"""Kafka source connector: public imports for the ``kafka`` package.

The implementation lives in ``connector.py``; there is no ``schemas.py``
because every stream is a caller-declared binding (design Decision 1). This
initializer only re-exports the public names, so the ``confluent-kafka``
driver still loads lazily on first extract and core stays pyarrow-only.
"""

from balt.connectors.kafka.connector import KafkaConnector, KafkaStream

__all__ = ["KafkaConnector", "KafkaStream"]
