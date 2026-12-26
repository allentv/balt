"""GitHub source connector: public imports for the ``github`` package.

The implementation lives in ``connector.py`` and the fixed declarations in
``schemas.py``; this package initializer only re-exports the public names, so
core stays pyarrow-only and HTTP stays on the standard library.
"""

from balt.connectors.github.connector import GitHubConnector, GitHubSettings
from balt.connectors.github.schemas import ISSUES_SCHEMA, ISSUES_SPEC

__all__ = [
    "ISSUES_SCHEMA",
    "ISSUES_SPEC",
    "GitHubConnector",
    "GitHubSettings",
]
