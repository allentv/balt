# Changelog — Amazon SQS connector

Notable changes to `balt.connectors.aws_sqs`, newest first.

## [Unreleased]

### Added

- Initial implementation: `AWSSqsConnector` and caller-declared
  `AWSSqsStream(spec, queue_url)` bindings with half-open `SentTimestamp`
  windowing over a drain-to-empty long-poll receive loop, the fixed envelope
  plus JSON body payload projection, `BALT_AWS_SQS_REGION` resolution
  (constructor → environment → AWS SDK chain) with credentials left to the
  SDK's standard chain, the never-delete guarantee with
  release-on-every-path visibility restoration, deterministic ordering
  (standard queues sorted by `(sent_timestamp, message_id)`, FIFO queues in
  receive order) with `message_id` dedupe, the lazy `boto3` import behind the
  `aws-sqs` extra (`pip install "balt-etl[aws-sqs]"`), and the five-case test
  suite in `tests/test_aws_sqs_connector.py` plus the contract-case module in
  `tests/contract_cases/aws_sqs.py`.
