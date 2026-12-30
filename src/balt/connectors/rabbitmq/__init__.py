"""RabbitMQ source connector: public imports for the ``rabbitmq`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so the ``pika`` driver still loads lazily on
first extract and core stays pyarrow-only. Streams are caller-declared
bindings, so — unlike the house schema-as-code connectors — there is no
``schemas.py``.
"""

from balt.connectors.rabbitmq.connector import RabbitMQConnector, RabbitMQStream

__all__ = ["RabbitMQConnector", "RabbitMQStream"]
