"""Slack source connector: public imports for the ``slack`` package.

The implementation lives in ``connector.py`` and the fixed stream schema in
``schemas.py``; this package initializer only re-exports the public names.
"""

from balt.connectors.slack.connector import (
    SlackApiError,
    SlackConnector,
    SlackSettings,
    SlackStream,
)
from balt.connectors.slack.schemas import SLACK_MESSAGES_SCHEMA, messages_stream_spec

__all__ = [
    "SLACK_MESSAGES_SCHEMA",
    "SlackApiError",
    "SlackConnector",
    "SlackSettings",
    "SlackStream",
    "messages_stream_spec",
]
