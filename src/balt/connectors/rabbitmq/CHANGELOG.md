# Changelog — RabbitMQ connector

## Unreleased

- Initial release: window-bounded, strictly non-destructive extraction over
  the thread-safe `pika.Connection` with `basic_get` in manual-ack mode
  (never acked — unacked deliveries requeue on connection close), the fixed
  message envelope plus JSON payload projection, half-open window filtering
  on the publisher-set AMQP `timestamp` property, `BALT_RABBITMQ_URL`
  configuration, and the `rabbitmq` install extra.
